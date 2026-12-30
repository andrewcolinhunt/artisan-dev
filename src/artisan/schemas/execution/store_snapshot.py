"""Top-down pinned Delta table versions for snapshot-isolated reads."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field, model_validator


class _SnapshotModel(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )


class TableVersion(_SnapshotModel):
    """A registered table's fixed Delta version, without copying its payloads."""

    table_path: str = Field(pattern=r"^[a-zA-Z_][a-zA-Z0-9_/-]*$", strict=True)
    version: int = Field(ge=0, strict=True)


class StoreSnapshot(_SnapshotModel):
    """Fixed Delta table versions captured top-down for snapshot-isolated reads."""

    tables: tuple[TableVersion, ...]

    @model_validator(mode="after")
    def _validate_membership(self) -> StoreSnapshot:
        names = [item.table_path for item in self.tables]
        if names != sorted(set(names)):
            msg = "Snapshot members must be unique and canonically ordered"
            raise ValueError(msg)
        return self

    def table(self, table_path: str) -> TableVersion | None:
        """Return the captured version of a table, or None if it did not exist."""
        return next(
            (item for item in self.tables if item.table_path == table_path), None
        )
