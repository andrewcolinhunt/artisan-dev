"""Self-contained worker staging marker (done.json) and file inventory schemas."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    model_validator,
)

from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    ContentDigest,
    SoftwareDigest,
)
from artisan.utils.dicts import share_nan


class _StageModel(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )


class StagedTableFile(_StageModel):
    """One staged Parquet file and its logical destination table."""

    table_path: str = Field(min_length=1, strict=True)
    filename: str = Field(pattern=r"^[a-zA-Z_][a-zA-Z0-9_-]*\.parquet$", strict=True)
    size_bytes: int = Field(gt=0, strict=True)
    row_count: int = Field(ge=0, strict=True)


class ExternalCarrier(_StageModel):
    """Staged external carrier file identified by its complete byte digest."""

    filename: str = Field(pattern=r"^carrier-[0-9a-f]{32}\.bin$", strict=True)
    digest: ContentDigest
    size_bytes: int = Field(ge=0, strict=True)

    @property
    def relative_path(self) -> str:
        """Return the content-addressed path within files_root."""
        return f"carriers/{self.digest[:2]}/{self.digest}.bin"

    @model_validator(mode="after")
    def _validate_name(self) -> ExternalCarrier:
        if self.filename != f"carrier-{self.digest}.bin":
            msg = "External carrier name must match its complete byte digest"
            raise ValueError(msg)
        return self


class ExternalBinding(_StageModel):
    """Associate an externally backed artifact ID with its staged carrier file."""

    artifact_id: ContentDigest
    filename: str = Field(pattern=r"^carrier-[0-9a-f]{32}\.bin$", strict=True)


class UnitDoneMarker(_StageModel):
    """Atomic completion marker written last to staging_root/<run>/<step>/unit_<i>/done.json."""

    domain: Literal["artisan.unit-done"] = "artisan.unit-done"
    pipeline_run_id: str = Field(min_length=1, strict=True)
    step_run_id: ContentDigest
    step_number: int = Field(ge=0, strict=True)
    unit_index: int = Field(ge=0, strict=True)
    unit_id: ContentDigest
    attempt: AssignmentAttempt
    status: Literal["completed", "failed"]
    match_key: ContentDigest | None = None
    recipe_digest: ContentDigest
    software_digest: SoftwareDigest
    software_cacheable: bool = Field(strict=True)
    read_beyond_inputs: bool = Field(strict=True)
    input_roles: tuple[str, ...] = ()
    output_roles: tuple[str, ...] = ()
    replay_of_unit_id: ContentDigest | None = None
    error: str | None = None
    duration_seconds: float | None = None
    required_runtime_keys: tuple[str, ...] = ()
    tables: tuple[StagedTableFile, ...] = ()
    carriers: tuple[ExternalCarrier, ...] = ()
    external_bindings: tuple[ExternalBinding, ...] = ()
    metadata: Annotated[dict[str, JsonValue], AfterValidator(share_nan)] = Field(
        default_factory=dict
    )

    @model_validator(mode="after")
    def _validate_inventory(self) -> UnitDoneMarker:
        if (
            self.attempt.assignment.step_run_id != self.step_run_id
            or self.attempt.assignment.unit_index != self.unit_index
            or self.attempt.recipe_digest != self.recipe_digest
            or self.attempt.software_digest != self.software_digest
        ):
            msg = "Unit done marker disagrees with its assignment attempt"
            raise ValueError(msg)
        names = [item.filename for item in self.tables]
        paths = [item.table_path for item in self.tables]
        carriers = [item.filename for item in self.carriers]
        bindings = [item.artifact_id for item in self.external_bindings]
        if any(
            values != sorted(set(values)) for values in (names, carriers, bindings)
        ) or len(paths) != len(set(paths)):
            msg = "Staged file inventories must be unique and canonically ordered"
            raise ValueError(msg)
        if {item.filename for item in self.external_bindings} != set(carriers):
            msg = "External bindings must name every staged carrier without orphans"
            raise ValueError(msg)
        return self
