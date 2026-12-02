"""Protect framework-owned fields in authored curator results."""

from __future__ import annotations

from collections.abc import Mapping

from artisan.schemas.execution.curator_cache import CURATOR_CACHE_PROOF_KEY
from artisan.schemas.execution.curator_carriers import CURATOR_CARRIER_INVENTORY_KEY

_RESERVED_METADATA = {
    "timings",
    "skip_reason",
    "status",
    "cancelled",
    "skipped",
    CURATOR_CACHE_PROOF_KEY,
    CURATOR_CARRIER_INVENTORY_KEY,
}


def validate_curator_metadata(metadata: Mapping[str, object]) -> None:
    """Reject authored metadata that would overwrite framework-owned fields."""
    if _RESERVED_METADATA.intersection(metadata):
        msg = "Curator metadata uses reserved framework keys"
        raise ValueError(msg)
