"""Closed inventory for one completed retained-result delivery."""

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

from artisan.schemas.execution.assignment import ContentDigest, SuccessfulDelivery
from artisan.utils.dicts import share_nan


class _SealModel(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )


class RetainedTableFile(_SealModel):
    """Exact Parquet bytes with a registered logical table destination."""

    table_path: str = Field(min_length=1, strict=True)
    filename: str = Field(pattern=r"^[a-zA-Z_][a-zA-Z0-9_-]*\.parquet$", strict=True)
    digest: ContentDigest
    size_bytes: int = Field(gt=0, strict=True)
    row_count: int = Field(ge=0, strict=True)


class ExternalCarrier(_SealModel):
    """Whole carrier bytes, independent of artifact or record identity."""

    filename: str = Field(pattern=r"^carrier-[0-9a-f]{32}\.bin$", strict=True)
    digest: ContentDigest
    size_bytes: int = Field(ge=0, strict=True)

    @model_validator(mode="after")
    def _validate_name(self) -> ExternalCarrier:
        if self.filename != f"carrier-{self.digest}.bin":
            msg = "External carrier name must match its complete byte digest"
            raise ValueError(msg)
        return self


class ExternalBinding(_SealModel):
    """One externally backed retained artifact's sealed carrier membership."""

    artifact_id: ContentDigest
    filename: str = Field(pattern=r"^carrier-[0-9a-f]{32}\.bin$", strict=True)


class StagedResultManifest(_SealModel):
    """Inventory and completion evidence for one staged worker delivery."""

    domain: Literal["artisan.retained-delivery"] = "artisan.retained-delivery"
    completion: SuccessfulDelivery
    projection_digest: ContentDigest
    tables: tuple[RetainedTableFile, ...]
    carriers: tuple[ExternalCarrier, ...] = ()
    external_bindings: tuple[ExternalBinding, ...] = ()
    metadata: Annotated[dict[str, JsonValue], AfterValidator(share_nan)] = Field(
        default_factory=dict
    )

    @model_validator(mode="after")
    def _validate_inventory(self) -> StagedResultManifest:
        names = [item.filename for item in self.tables]
        paths = [item.table_path for item in self.tables]
        carriers = [item.filename for item in self.carriers]
        bindings = [item.artifact_id for item in self.external_bindings]
        if any(
            values != sorted(set(values)) for values in (names, carriers, bindings)
        ) or len(paths) != len(set(paths)):
            msg = "Retained seal inventories must be unique and canonically ordered"
            raise ValueError(msg)
        if {item.filename for item in self.external_bindings} != set(carriers):
            msg = "External bindings must name every sealed carrier without orphans"
            raise ValueError(msg)
        return self
