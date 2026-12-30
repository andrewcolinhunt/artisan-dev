"""Bounded inspection wrapper over :func:`artisan.visualization.reuse.explain_reuse`."""

from __future__ import annotations

from typing import Any

from artisan.errors import OutcomeSelectionError
from artisan.inspection._boundary import invalid_input
from artisan.inspection._evidence import ensure_fits
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.visualization.reuse import explain_reuse

_MAX_NAMES = 50


def explain_reuse_payload(
    root: str,
    *,
    pipeline_run_id: str,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> dict[str, Any]:
    """Explain one step, naming changed settings and inputs but never values."""
    try:
        explanation = explain_reuse(
            root,
            pipeline_run_id,
            step_name=step_name,
            step_number=step_number,
            step_run_id=step_run_id,
            files_root=files_root,
            storage=storage,
        )
    except OutcomeSelectionError as exc:
        invalid_input(exc.envelope.field or "step_name", str(exc))
    settings = explanation.settings_changed
    payload: dict[str, Any] = {
        "projection_version": "1",
        "follow_up": None,
        **explanation.model_dump(mode="json"),
        "settings_changed": settings[:_MAX_NAMES],
        "omitted_setting_count": max(0, len(settings) - _MAX_NAMES),
    }
    return ensure_fits(payload)
