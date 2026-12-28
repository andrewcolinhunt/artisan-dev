"""Private content bindings for explicitly prepared native environments."""

from __future__ import annotations

import hashlib
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Final, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from artisan.schemas.execution.worker_transport import PayloadFile, RuntimeCompatibility
from artisan.utils.hashing import canonical_json_bytes

NATIVE_WHEEL_DIRECTORY = ".artisan-wheels"
NATIVE_OVERLAY_DIRECTORY = ".artisan-overlays"
NATIVE_BINDING_FILENAME = ".artisan-native.json"
NATIVE_DEPENDENCIES_FILENAME = ".artisan-dependencies.json"
NATIVE_PENDING_FILENAME = ".artisan-native.pending.json"
NATIVE_ACTIVATION_FILENAME = ".artisan-activation.json"
DEFAULT_LICENSE_PATTERNS: Final[tuple[str, ...]] = (
    "AUTHORS*",
    "COPYING*",
    "LICEN[CS]E*",
    "NOTICE*",
)

_RESERVED_TOP_LEVEL = frozenset(
    {
        ".pixi",
        NATIVE_WHEEL_DIRECTORY,
        NATIVE_OVERLAY_DIRECTORY,
        NATIVE_BINDING_FILENAME,
        NATIVE_DEPENDENCIES_FILENAME,
        NATIVE_PENDING_FILENAME,
        NATIVE_ACTIVATION_FILENAME,
    }
)


def is_overlay_root(root: str) -> bool:
    """Return whether a captured package root belongs to an overlay package."""
    parts = PurePosixPath(root).parts
    return len(parts) == 2 and parts[0] == NATIVE_OVERLAY_DIRECTORY


def overlay_root_for(canonical_name: str) -> str:
    """Return the host-path-free virtual root for one canonical overlay package."""
    return f"{NATIVE_OVERLAY_DIRECTORY}/{canonical_name}"


class _PreparedModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class EnvironmentFile(PayloadFile):
    """Captured source bytes and executable permissions."""

    executable: int = Field(default=0, ge=0, le=0o111, strict=True)

    @model_validator(mode="after")
    def _validate_executable(self) -> EnvironmentFile:
        if self.executable & ~0o111:
            msg = "Environment executable permissions contain non-executable bits"
            raise ValueError(msg)
        return self


class SourcePayload(_PreparedModel):
    """One static source file's logical installed wheel path."""

    path: str
    source: str


class LocalPackageSource(_PreparedModel):
    """Qualified selected files and a conservative bounded membership check."""

    root: str
    name: str = Field(min_length=1, strict=True)
    version: str = Field(min_length=1, strict=True)
    files: tuple[str, ...] = Field(min_length=1)
    payloads: tuple[SourcePayload, ...] = Field(min_length=1)
    scan_roots: tuple[str, ...] = Field(min_length=1)
    license_patterns: tuple[str, ...] = DEFAULT_LICENSE_PATTERNS
    membership_sha256: str = Field(pattern=r"^[0-9a-f]{64}$", strict=True)
    # Exclude unset placeholders so packages without a README keep byte-identical
    # serialization and software digests.
    readme_placeholder: str | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    @property
    def virtual_readme_placeholder(self) -> str | None:
        """Return the manifest-root-relative README placeholder path, if any."""
        if self.readme_placeholder is None:
            return None
        return str(PurePosixPath(self.root) / self.readme_placeholder)

    @model_validator(mode="after")
    def _validate_paths(self) -> LocalPackageSource:
        paths = [*self.files, *self.scan_roots]
        paths.extend(
            path for payload in self.payloads for path in (payload.path, payload.source)
        )
        if self.root != ".":
            paths.append(self.root)
            first_part = PurePosixPath(self.root).parts[0]
            if first_part == NATIVE_OVERLAY_DIRECTORY:
                if self.root != overlay_root_for(self.name):
                    msg = "Overlay package root must match its canonical distribution name"
                    raise ValueError(msg)
            elif first_part in _RESERVED_TOP_LEVEL:
                msg = "Local package root cannot use a reserved Artisan top-level directory"
                raise ValueError(msg)
        for value in paths:
            path = PurePosixPath(value)
            if (
                path.is_absolute()
                or ".." in path.parts
                or str(path) != value
                or value == "."
                or "\\" in value
                or ":" in value
            ):
                msg = "Local package paths must remain canonical and relative"
                raise ValueError(msg)
        if self.readme_placeholder is not None:
            if not _is_canonical_relative_input_path(self.readme_placeholder):
                msg = (
                    "Local package README placeholder must be an exact canonical "
                    "relative path inside the package root"
                )
                raise ValueError(msg)
            if self.readme_placeholder in self.files:
                msg = (
                    "Local package README placeholder must be disjoint from "
                    "captured package files"
                )
                raise ValueError(msg)
        if self.files != tuple(sorted(set(self.files))) or self.scan_roots != tuple(
            sorted(set(self.scan_roots))
        ):
            msg = (
                "Local source file and scan-root inventories must be sorted and unique"
            )
            raise ValueError(msg)
        if self.license_patterns != tuple(sorted(set(self.license_patterns))) or any(
            not pattern or "/" in pattern or "\\" in pattern
            for pattern in self.license_patterns
        ):
            msg = (
                "Local package license patterns must be unique sorted root-local globs"
            )
            raise ValueError(msg)
        targets = [payload.path for payload in self.payloads]
        if targets != sorted(set(targets)) or any(
            payload.source not in self.files for payload in self.payloads
        ):
            msg = "Local source payloads must uniquely map captured files"
            raise ValueError(msg)
        return self


def _is_canonical_relative_input_path(value: str) -> bool:
    path = PurePosixPath(value)
    return not (
        not value
        or value == "."
        or path.is_absolute()
        or PureWindowsPath(value).drive
        or ".." in path.parts
        or "\\" in value
        or ":" in value
        or "__pycache__" in path.parts
        or path.parts[0] in _RESERVED_TOP_LEVEL
        or any(character in value for character in "*?[]")
        or str(path) != value
    )


def _validate_placeholder_path(value: str) -> None:
    path = PurePosixPath(value)
    if (
        not _is_canonical_relative_input_path(value)
        or not value.endswith(".whl")
        or path.name == ".whl"
    ):
        msg = "Placeholder paths must be exact canonical relative wheel paths inside the root"
        raise ValueError(msg)


class EnvironmentSource(_PreparedModel):
    """Canonical sliced environment projection and its referenced file closure."""

    manifest_name: Literal["pixi.toml", "pyproject.toml"]
    name: str = Field(pattern=r"^[a-zA-Z0-9_-]+$", strict=True)
    selected_manifest_sha256: str = Field(pattern=r"^[0-9a-f]{64}$", strict=True)
    selected_lock_sha256: str = Field(pattern=r"^[0-9a-f]{64}$", strict=True)
    files: tuple[EnvironmentFile, ...] = ()
    packages: tuple[LocalPackageSource, ...] = ()
    placeholders: tuple[str, ...] = ()

    @property
    def readme_placeholders(self) -> tuple[str, ...]:
        """Return sorted unique manifest-root-relative README placeholder paths."""
        return tuple(
            sorted(
                {
                    virtual
                    for package in self.packages
                    if (virtual := package.virtual_readme_placeholder) is not None
                }
            )
        )

    @model_validator(mode="after")
    def _validate_files(self) -> EnvironmentSource:
        paths = [item.path for item in self.files]
        if any("__pycache__" in PurePosixPath(path).parts for path in paths):
            msg = "Authored environment inputs cannot include interpreter caches"
            raise ValueError(msg)
        if paths != sorted(set(paths)):
            msg = "Source files must be unique and sorted"
            raise ValueError(msg)
        if self.manifest_name in paths or "pixi.lock" in paths:
            msg = (
                "Environment source files must not include raw manifest or lock; "
                "use selected_manifest_sha256 and selected_lock_sha256"
            )
            raise ValueError(msg)
        roots = [package.root for package in self.packages]
        if roots != sorted(set(roots)):
            msg = "Local package roots must be unique and sorted"
            raise ValueError(msg)
        path_set = set(paths)
        for package in self.packages:
            if any(
                str(PurePosixPath(package.root) / name) not in path_set
                for name in package.files
            ):
                msg = (
                    "Local package files must belong to the captured environment source"
                )
                raise ValueError(msg)
        for placeholder in self.placeholders:
            _validate_placeholder_path(placeholder)
        if list(self.placeholders) != sorted(set(self.placeholders)):
            msg = "Placeholder wheel paths must be unique and sorted"
            raise ValueError(msg)
        placeholder_set = set(self.placeholders)
        if not placeholder_set.isdisjoint(path_set):
            msg = "Placeholder wheel paths must be disjoint from captured source files"
            raise ValueError(msg)
        readme_placeholder_set = set(self.readme_placeholders)
        if not readme_placeholder_set.isdisjoint(path_set):
            msg = (
                "Local package README placeholders must be disjoint from "
                "captured source files"
            )
            raise ValueError(msg)
        if not readme_placeholder_set.isdisjoint(placeholder_set):
            msg = (
                "Local package README placeholders must be disjoint from "
                "placeholder wheel paths"
            )
            raise ValueError(msg)
        if not readme_placeholder_set.isdisjoint({self.manifest_name, "pixi.lock"}):
            msg = (
                "Local package README placeholders must not duplicate raw "
                "manifest or lock"
            )
            raise ValueError(msg)
        all_paths = (
            path_set
            | placeholder_set
            | readme_placeholder_set
            | {self.manifest_name, "pixi.lock"}
        )
        directories: set[str] = set()
        for entry in all_paths:
            parent = PurePosixPath(entry).parent
            while parent != PurePosixPath("."):
                directories.add(str(parent))
                parent = parent.parent
        if all_paths & directories:
            msg = "Environment files and placeholders cannot overlap as file and directory paths"
            raise ValueError(msg)
        return self

    @property
    def digest(self) -> str:
        """Identify the selected source without physical source paths."""
        return _digest("artisan.environment-source", self.model_dump(mode="json"))


class DerivedWheel(_PreparedModel):
    """A local wheel bound to captured source, declared builder recipe and bytes."""

    name: str = Field(min_length=1, strict=True)
    version: str = Field(min_length=1, strict=True)
    source_root: str
    source_digest: str = Field(pattern=r"^[0-9a-f]{64}$", strict=True)
    builder_digest: str = Field(pattern=r"^[0-9a-f]{64}$", strict=True)
    filename: str = Field(min_length=1, strict=True)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$", strict=True)

    @field_validator("filename")
    @classmethod
    def _validate_filename(cls, value: str) -> str:
        if (
            PurePosixPath(value).name != value
            or "\\" in value
            or not value.endswith(".whl")
        ):
            msg = "Derived wheel filename must name one ordinary wheel file"
            raise ValueError(msg)
        return value


class PreparedDependencies(_PreparedModel):
    """Installed third-party packages, without any local package code."""

    name: str
    manifest_name: Literal["pixi.toml", "pyproject.toml"]
    platform: str = Field(min_length=1, strict=True)
    pixi_version: Literal["0.83.0"] = "0.83.0"
    workspace: Path
    prefix: Path

    @model_validator(mode="after")
    def _validate_locations(self) -> PreparedDependencies:
        _validate_installation(self.workspace, self.prefix, self.name)
        return self


class PreparedNativeEnvironment(_PreparedModel):
    """Completed recipe and build identity with managed installation locations.

    ``workspace`` and ``prefix`` hold the installed dependencies. ``code`` is the
    separate directory of a locally prepared target. It holds the completion record
    and, when there are local packages, a Python environment layered over ``prefix``.
    It is unset where dependencies and local packages share one prefix, as in
    container images.
    """

    source: EnvironmentSource
    platform: str = Field(min_length=1, strict=True)
    pixi_version: Literal["0.83.0"] = "0.83.0"
    wheels: tuple[DerivedWheel, ...] = ()
    compatibility: RuntimeCompatibility | None = None
    workspace: Path
    prefix: Path
    # Container and image digests cover this whole model, so an unset location
    # must not appear in its serialized form.
    code: Path | None = Field(default=None, exclude_if=lambda value: value is None)

    @model_validator(mode="after")
    def _validate_locations(self) -> PreparedNativeEnvironment:
        _validate_installation(self.workspace, self.prefix, self.source.name)
        if self.code is not None and not self.code.is_absolute():
            msg = "Prepared native paths must be absolute"
            raise ValueError(msg)
        packages = {package.root: package for package in self.source.packages}
        roots = [wheel.source_root for wheel in self.wheels]
        if len(roots) != len(set(roots)) or set(roots) != packages.keys():
            msg = "Derived wheels must uniquely bind captured local package roots"
            raise ValueError(msg)
        for wheel in self.wheels:
            package = packages[wheel.source_root]
            if wheel.name != package.name or wheel.version != package.version:
                msg = "Derived wheel identity differs from captured package metadata"
                raise ValueError(msg)
        return self

    @property
    def dependencies(self) -> PreparedDependencies:
        """Describe the installed dependencies this target runs on."""
        return PreparedDependencies(
            name=self.source.name,
            manifest_name=self.source.manifest_name,
            platform=self.platform,
            pixi_version=self.pixi_version,
            workspace=self.workspace,
            prefix=self.prefix,
        )

    @property
    def executable_directories(self) -> tuple[Path, ...]:
        """List program directories in lookup order, local packages first."""
        dependencies = self.prefix / "bin"
        if self.code is None or not self.wheels:
            return (dependencies,)
        return (self.code / "bin", dependencies)

    @property
    def digest(self) -> str:
        """Bind preparation inputs independently of runtime observations.

        Assignment software identity also includes its selected transport
        compatibility and launcher/provider identity. This digest alone is not
        a cache equivalence claim across execution targets.
        """
        return _digest(
            "artisan.prepared-native",
            self.model_dump(
                mode="json", exclude={"workspace", "prefix", "code", "compatibility"}
            ),
        )


def _validate_installation(workspace: Path, prefix: Path, name: str) -> None:
    if not workspace.is_absolute() or not prefix.is_absolute():
        msg = "Prepared native paths must be absolute"
        raise ValueError(msg)
    if prefix != workspace / ".pixi" / "envs" / name:
        msg = "Prepared native prefix must be installed at its final workspace path"
        raise ValueError(msg)


def _digest(domain: str, descriptor: object) -> str:
    return hashlib.sha256(
        domain.encode() + b"\0" + canonical_json_bytes(descriptor)
    ).hexdigest()
