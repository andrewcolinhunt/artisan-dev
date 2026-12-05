"""Pipeline configuration schema for orchestration."""

from __future__ import annotations

import tempfile

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from artisan.schemas.enums import CachePolicy, FailurePolicy
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.utils.application_modules import validate_application_modules
from artisan.utils.path import uri_join, uri_parent


class PipelineConfig(BaseModel):
    """Configuration for a pipeline execution.

    This is the orchestrator-level configuration, set once per pipeline.
    Worker dispatch carries validated storage, runtime and preservation settings.
    """

    application_modules: tuple[str, ...] = Field(
        default=(),
        description="Resolved trusted application modules; no worker environment merge.",
    )

    @field_validator("application_modules", mode="before")
    @classmethod
    def _validate_application_modules(cls, value: object) -> tuple[str, ...]:
        return validate_application_modules(value)

    name: str = Field(..., description="Pipeline identifier.")
    pipeline_run_id: str = Field(
        default="",
        description="Unique identifier for this pipeline run session.",
    )
    delta_root: str = Field(..., description="Root URI for Delta Lake tables.")
    staging_root: str = Field(..., description="Root URI for worker staging files.")
    working_root: str = Field(
        default_factory=tempfile.gettempdir,
        description="Root path for worker sandboxes. Always local.",
    )
    failure_policy: FailurePolicy = Field(
        default=FailurePolicy.CONTINUE,
        description="Default failure handling (CONTINUE or FAIL_FAST).",
    )
    cache_policy: CachePolicy = Field(
        default=CachePolicy.ALL_SUCCEEDED,
        description="Default policy for which terminal steps qualify as cache hits.",
    )
    default_step_runner: str = Field(
        default="local",
        description=(
            "Stable default step-runner name. External providers must supply "
            "the corresponding runtime instance when resuming."
        ),
    )
    preserve_staging: bool = Field(
        default=False,
        description=(
            "Keep staging after verified commitment. Uncommitted staging is "
            "always retained, including on cancellation."
        ),
    )
    recover_staging: bool = Field(
        default=True,
        description=(
            "Resume selected recorded claims and frozen terminal plans. Requires "
            "exclusive orchestrator/repair write access to the store."
        ),
    )
    preserve_working: bool = Field(
        default=False,
        description="Debug flag to preserve sandbox after execution.",
    )
    skip_cache: bool = Field(
        default=False,
        description="Bypass all cache lookups (step-level and execution-level).",
    )
    files_root: str | None = Field(
        default=None,
        description=(
            "Root for Artisan-managed external files. "
            "Auto-derived beside delta_root when omitted."
        ),
    )
    storage: StorageConfig = Field(
        default_factory=StorageConfig,
        description="Storage configuration.",
    )

    model_config = ConfigDict(extra="forbid", frozen=True)

    @model_validator(mode="after")
    def _default_files_root(self) -> PipelineConfig:
        """Validate local storage and derive files_root when not explicitly set."""
        from artisan.storage.io.retained_store import require_local_storage

        require_local_storage(
            self.storage,
            roots=tuple(
                root
                for root in (self.delta_root, self.staging_root, self.files_root)
                if root is not None
            ),
        )
        if self.files_root is None:
            object.__setattr__(
                self, "files_root", uri_join(uri_parent(self.delta_root), "files")
            )
        return self
