"""The table versions and completed commits that a fixed view of a store shows."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field, model_validator

from artisan.schemas.execution.assignment import ContentDigest


class _SnapshotModel(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )


class TableVersion(_SnapshotModel):
    """A registered table's fixed Delta version, without copying its payloads."""

    table_path: str = Field(pattern=r"^[a-zA-Z_][a-zA-Z0-9_/-]*$", strict=True)
    version: int = Field(ge=0, strict=True)


class CompletedControl(_SnapshotModel):
    """Exact completed logical ownership visible to one reader."""

    logical_commit_id: str = Field(min_length=1, strict=True)
    commit_kind: str = Field(min_length=1, strict=True)
    step_run_id: ContentDigest
    recovery_batch_id: ContentDigest | None = None
    plan_digest: ContentDigest


class StoreSnapshot(_SnapshotModel):
    """A complete-owner view at fixed table versions, separate from live queries.

    Versions freeze physical membership; control identities freeze logical
    visibility. Readers still validate registered schemas and exact owner plans.
    This record contains no artifact payloads and grants no import authority.
    """

    tables: tuple[TableVersion, ...]
    controls: tuple[CompletedControl, ...]

    @model_validator(mode="after")
    def _validate_membership(self) -> StoreSnapshot:
        for names in (
            [item.table_path for item in self.tables],
            [item.logical_commit_id for item in self.controls],
        ):
            if names != sorted(set(names)):
                msg = "Snapshot members must be unique and canonically ordered"
                raise ValueError(msg)
        return self

    def table(self, table_path: str) -> TableVersion | None:
        """Return the captured version of a table, or None if it did not exist."""
        return next(
            (item for item in self.tables if item.table_path == table_path), None
        )
