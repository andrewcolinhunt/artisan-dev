"""One canonical Pixi source for worker or command software."""

from __future__ import annotations

from collections.abc import Sequence
from importlib.resources.abc import Traversable
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, field_validator


class Environment(BaseModel):
    """Declare software without reading files or provisioning an environment.

    The manifest and its sibling lock are authoritative. Activation scripts,
    local package inputs, optional pure-Python overlay packages, and extra
    files declared in the manifest are captured during explicit preparation. A
    package resource must expose its parent.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, arbitrary_types_allowed=True)

    manifest: Path | Traversable = Field(exclude=True, repr=False)
    name: str = Field(default="default", pattern=r"^[a-zA-Z0-9_-]+$", strict=True)
    extra_packages: tuple[Path, ...] = Field(default=(), exclude=True, repr=False)

    @field_validator("manifest")
    @classmethod
    def _validate_manifest(cls, value: Path | Traversable) -> Path | Traversable:
        if value.name not in {"pixi.toml", "pyproject.toml"}:
            msg = "Environment requires pixi.toml or pyproject.toml"
            raise ValueError(msg)
        if isinstance(value, Path) and not value.is_absolute():
            msg = "Environment manifest paths must be explicitly absolute"
            raise ValueError(msg)
        if not isinstance(getattr(value, "parent", None), (Path, Traversable)):
            msg = "Environment package resources must expose their parent directory"
            raise ValueError(msg)
        return value

    @field_validator("extra_packages", mode="before")
    @classmethod
    def _validate_extra_packages(cls, value: object) -> tuple[Path, ...]:
        if isinstance(value, (str, bytes, Path)) or not isinstance(value, Sequence):
            msg = "Environment extra_packages must be a sequence of explicit absolute paths"
            raise ValueError(msg)
        paths: list[Path] = []
        seen: set[Path] = set()
        for entry in value:
            if not isinstance(entry, Path):
                msg = "Environment extra_packages entries must be Path objects"
                raise ValueError(msg)
            if not entry.is_absolute() or ".." in entry.parts:
                msg = (
                    f"Environment extra_packages path {str(entry)!r} must be an "
                    "explicit absolute path without '..'"
                )
                raise ValueError(msg)
            if entry in seen:
                msg = f"Duplicate Environment extra_packages path: {entry}"
                raise ValueError(msg)
            seen.add(entry)
            paths.append(entry)
        return tuple(sorted(paths, key=str))

    @classmethod
    def from_pixi(
        cls,
        manifest: str | Path | Traversable,
        *,
        name: str = "default",
        extra_packages: Sequence[str | Path] = (),
    ) -> Environment:
        """Record an explicit manifest path or package resource and selection.

        Args:
            manifest: Path or package resource pointing to ``pixi.toml`` or
                ``pyproject.toml``.
            name: Pixi environment name inside the manifest. Defaults to
                ``"default"``.
            extra_packages: Optional sequence of explicit absolute directories
                containing pure-Python static Hatch packages layered onto the
                locked base environment without duplicating ``pixi.lock``.
        """
        if isinstance(extra_packages, (str, bytes, Path)) or not isinstance(
            extra_packages, Sequence
        ):
            msg = "Environment extra_packages must be a sequence of explicit absolute paths"
            raise ValueError(msg)
        converted: list[Path] = []
        for entry in extra_packages:
            if isinstance(entry, str):
                converted.append(Path(entry))
            elif isinstance(entry, Path):
                converted.append(entry)
            else:
                msg = "Environment extra_packages entries must be str or Path"
                raise ValueError(msg)
        return cls(
            manifest=Path(manifest) if isinstance(manifest, str) else manifest,
            name=name,
            extra_packages=tuple(converted),
        )
