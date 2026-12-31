"""Private content bindings for explicitly prepared native environments."""

from __future__ import annotations

import hashlib
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Literal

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


class LocalPackageSource(_PreparedModel):
    """Captured PEP 517 local package metadata and source-tree fingerprint."""

    root: str
    name: str = Field(min_length=1, strict=True)
    version: str = Field(min_length=1, strict=True)
    top_level_modules: tuple[str, ...] = ()
    source_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$", strict=True)
    # Exclude unset ignored_readme so packages without an unpackaged README keep
    # minimal serialization.
    ignored_readme: str | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    @model_validator(mode="after")
    def _validate_package(self) -> LocalPackageSource:
        if self.root != ".":
            path = PurePosixPath(self.root)
            if (
                path.is_absolute()
                or ".." in path.parts
                or str(path) != self.root
                or "\\" in self.root
                or ":" in self.root
            ):
                msg = "Local package root must remain canonical and relative"
                raise ValueError(msg)
            first_part = path.parts[0]
            if first_part == NATIVE_OVERLAY_DIRECTORY:
                if self.root != overlay_root_for(self.name):
                    msg = "Overlay package root must match its canonical distribution name"
                    raise ValueError(msg)
            elif first_part in _RESERVED_TOP_LEVEL:
                msg = "Local package root cannot use a reserved Artisan top-level directory"
                raise ValueError(msg)
        if self.top_level_modules != tuple(sorted(set(self.top_level_modules))) or any(
            not module.isidentifier() for module in self.top_level_modules
        ):
            msg = "Local package top-level modules must be sorted unique identifiers"
            raise ValueError(msg)
        if self.ignored_readme is not None and not _is_canonical_relative_input_path(
            self.ignored_readme
        ):
            msg = (
                "Local package ignored README must be an exact canonical "
                "relative path inside the package root"
            )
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
        for placeholder in self.placeholders:
            _validate_placeholder_path(placeholder)
        if list(self.placeholders) != sorted(set(self.placeholders)):
            msg = "Placeholder wheel paths must be unique and sorted"
            raise ValueError(msg)
        placeholder_set = set(self.placeholders)
        if not placeholder_set.isdisjoint(path_set):
            msg = "Placeholder wheel paths must be disjoint from captured source files"
            raise ValueError(msg)
        all_paths = path_set | placeholder_set | {self.manifest_name, "pixi.lock"}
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
    """A built local wheel bound by its semantic content digest."""

    name: str = Field(min_length=1, strict=True)
    version: str = Field(min_length=1, strict=True)
    source_root: str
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
    pixi_version: str = Field(default="unknown", min_length=1, strict=True)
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
    pixi_version: str = Field(default="unknown", min_length=1, strict=True)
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
