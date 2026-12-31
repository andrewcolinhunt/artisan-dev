"""Optional replay configuration and diagnostic records under _artisan/diagnostics/replay/."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from contextlib import suppress
from typing import TYPE_CHECKING

from fsspec import AbstractFileSystem

from artisan.errors import StoreIntegrityError
from artisan.execution.compute.prepared import freeze_runtime_injections
from artisan.schemas.execution.assignment import DeliveryIdentity, StagedDelivery
from artisan.schemas.execution.retained_replay import (
    RetainedReplayConfiguration,
    RetainedReplayDiagnostic,
    RetainedReplayDiagnosticRecord,
)
from artisan.storage.core.store_format import assert_retained_store
from artisan.storage.io.publication import publish_immutable_bytes
from artisan.utils.hashing import canonical_json_bytes
from artisan.utils.path import uri_join

if TYPE_CHECKING:
    from artisan.storage.io.retained_commit import RetainedCommitter

_LOGGER = logging.getLogger(__name__)


def record_replay_configuration(
    unit_id: str,
    runtime_env: Mapping[str, str],
    *,
    delta_root: str,
    fs: AbstractFileSystem,
) -> None:
    """Persist required runtime key names (never secret values) for one unit."""
    try:
        publish_replay_configuration(
            capture_replay_configuration(unit_id, runtime_env),
            delta_root=delta_root,
            fs=fs,
        )
    except Exception as error:
        with suppress(Exception):
            _LOGGER.warning(
                "Replay configuration unavailable for unit %s (%s)",
                unit_id,
                type(error).__name__,
            )


def capture_replay_configuration(
    unit_id: str,
    runtime_env: Mapping[str, str],
) -> RetainedReplayConfiguration:
    """Capture exact required runtime key names without persisting values."""
    return RetainedReplayConfiguration(
        unit_id=unit_id,
        status="available",
        required_runtime_keys=tuple(sorted(freeze_runtime_injections(runtime_env))),
    )


def publish_replay_configuration(
    configuration: RetainedReplayConfiguration,
    *,
    delta_root: str,
    fs: AbstractFileSystem,
) -> None:
    """Publish optional replay runtime-key metadata under diagnostics/replay/."""
    assert_retained_store(delta_root, fs)
    configuration = RetainedReplayConfiguration.model_validate(configuration)
    publish_immutable_bytes(
        fs,
        _config_path(delta_root, configuration.unit_id),
        canonical_json_bytes(configuration.model_dump(mode="json")),
    )


def read_replay_configuration(
    unit_id: str,
    *,
    delta_root: str,
    fs: AbstractFileSystem,
) -> RetainedReplayConfiguration:
    """Read required runtime keys for ``unit_id``, or return explicit unavailable."""
    assert_retained_store(delta_root, fs)
    path = _config_path(delta_root, unit_id)
    if not fs.exists(path):
        return RetainedReplayConfiguration(
            unit_id=unit_id,
            status="unavailable",
            unavailable_reason="No runtime replay configuration was captured",
        )
    with fs.open(path, "rb", cache_type="none") as stream:
        encoded = stream.read()
    configuration = RetainedReplayConfiguration.model_validate_json(encoded)
    if configuration.unit_id != unit_id:
        msg = "Replay configuration belongs to another unit"
        raise StoreIntegrityError(msg)
    return configuration


def record_replay_diagnostic(
    source: StagedDelivery | DeliveryIdentity,
    diagnostic: RetainedReplayDiagnostic,
    *,
    delta_root: str,
    fs: AbstractFileSystem,
) -> None:
    """Record optional replay diagnostic selection."""
    try:
        publish_replay_diagnostic(source, diagnostic, delta_root=delta_root, fs=fs)
    except Exception as error:
        with suppress(Exception):
            _LOGGER.warning(
                "Replay diagnostic unavailable for unit %s (%s)",
                _source_delivery(source).delivery_id,
                type(error).__name__,
            )


def record_selected_failed_replay_diagnostic(
    delivery: DeliveryIdentity,
    diagnostic: RetainedReplayDiagnostic,
    *,
    committer: RetainedCommitter,
) -> None:
    """Record replay diagnostic metadata only for an accepted failed replay unit."""
    from artisan.storage.core.execution_source import read_execution_source

    try:
        source = read_execution_source(committer, delivery.delivery_id)
        if source is None or not source.is_failed:
            return
        publish_replay_diagnostic(
            delivery, diagnostic, delta_root=committer.delta_root, fs=committer.fs
        )
    except Exception as error:
        with suppress(Exception):
            _LOGGER.warning(
                "Replay diagnostic unavailable for unit %s (%s)",
                delivery.delivery_id,
                type(error).__name__,
            )


def publish_replay_diagnostic(
    source: StagedDelivery | DeliveryIdentity,
    diagnostic: RetainedReplayDiagnostic,
    *,
    delta_root: str,
    fs: AbstractFileSystem,
) -> None:
    """Persist diagnostic replay selection under diagnostics/replay/."""
    assert_retained_store(delta_root, fs)
    delivery = _source_delivery(source)
    record = RetainedReplayDiagnosticRecord(delivery=delivery, diagnostic=diagnostic)
    publish_immutable_bytes(
        fs,
        _diagnostic_path(delta_root, delivery.delivery_id),
        canonical_json_bytes(record.model_dump(mode="json")),
    )


def read_replay_diagnostic(
    unit_id: str,
    *,
    delta_root: str,
    fs: AbstractFileSystem,
) -> RetainedReplayDiagnostic | None:
    """Read optional replay diagnostic metadata for ``unit_id``, or None."""
    assert_retained_store(delta_root, fs)
    path = _diagnostic_path(delta_root, unit_id)
    if not fs.exists(path):
        return None
    with fs.open(path, "rb", cache_type="none") as stream:
        encoded = stream.read()
    record = RetainedReplayDiagnosticRecord.model_validate_json(encoded)
    if record.delivery.delivery_id != unit_id:
        msg = "Replay diagnostic belongs to another unit"
        raise StoreIntegrityError(msg)
    return record.diagnostic


def _source_delivery(source: StagedDelivery | DeliveryIdentity) -> DeliveryIdentity:
    return source.delivery if isinstance(source, StagedDelivery) else source


def _config_path(delta_root: str, unit_id: str) -> str:
    return uri_join(
        delta_root, "_artisan", "diagnostics", "replay", unit_id, "configuration.json"
    )


def _diagnostic_path(delta_root: str, unit_id: str) -> str:
    return uri_join(
        delta_root, "_artisan", "diagnostics", "replay", unit_id, "diagnostic.json"
    )
