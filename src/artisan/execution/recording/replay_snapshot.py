"""Per-unit replay capture, including exact occurrences and worker observations."""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, TypedDict

from pydantic import BaseModel, SecretBytes, SecretStr

from artisan.errors import ArtisanError, ErrorCode
from artisan.execution.recording.commands import CommandRecorder
from artisan.registry.resolve import operation_identity
from artisan.schemas.execution.replay import (
    ReplayAssociation,
    ReplayReplacement,
    ReplaySnapshot,
)
from artisan.utils.configuration_secrets import (
    credential_name,
    credential_url,
)
from artisan.utils.json import child_pointer, set_pointer

if TYPE_CHECKING:
    from artisan.operations.base.operation_definition import OperationDefinition
    from artisan.schemas.execution.worker_config import WorkerConfig


def operation_behavior(operation: OperationDefinition) -> dict[str, Any]:
    """Serialize execution-relevant class declarations outside model fields."""
    return {
        "inputs": {
            key: spec.model_dump(mode="json") for key, spec in operation.inputs.items()
        },
        **(
            {"shared_input_roles": list(operation.shared_input_roles)}
            if operation.shared_input_roles
            else {}
        ),
        "outputs": {
            key: spec.model_dump(mode="json") for key, spec in operation.outputs.items()
        },
        **{
            key: getattr(operation, key)
            for key in (
                "runtime_defined_inputs",
                "independent_input_streams",
                "hydrate_inputs",
                "per_artifact_dispatch",
            )
        },
        "execute_as_tool": operation.run_function_as_command,
    }


def runtime_roots(worker_config: WorkerConfig) -> dict[str, str | None]:
    """Return only root context, never storage credentials or worker environment."""
    return {
        key: getattr(worker_config, key)
        for key in (
            "delta_root",
            "working_root",
            "staging_root",
            "files_root",
            "failure_logs_root",
        )
    }


def same_configuration_structure(current: Any, recorded: Any) -> bool:
    """Reject new nested defaults and removed fields during reconstruction."""
    if isinstance(current, dict) and isinstance(recorded, dict):
        return current.keys() == recorded.keys() and all(
            same_configuration_structure(current[key], recorded[key]) for key in current
        )
    if isinstance(current, list) and isinstance(recorded, list):
        return len(current) == len(recorded) and all(
            same_configuration_structure(a, b)
            for a, b in zip(current, recorded, strict=True)
        )
    return not isinstance(current, (dict, list)) and not isinstance(
        recorded, (dict, list)
    )


def _configuration(
    operation: OperationDefinition,
    sensitive_values: tuple[str, ...] = (),
) -> tuple[dict[str, Any], list[ReplayReplacement]]:
    slots: list[ReplayReplacement] = []
    values: dict[str, Any] = {}

    def visit(
        value: Any,
        path: str,
        key: str = "",
    ) -> None:
        secret = isinstance(value, (SecretStr, SecretBytes))
        raw = value.get_secret_value() if secret else value
        if (
            path
            and raw is not None
            and (secret or credential_name(key) or credential_url(raw))
        ):
            slots.append(ReplayReplacement(pointer=path))
            values[path] = raw.decode() if isinstance(raw, bytes) else raw
        elif isinstance(value, BaseModel):
            for name in type(value).model_fields:
                visit(getattr(value, name), child_pointer(path, name), name)
        elif isinstance(value, dict):
            for name, item in value.items():
                visit(item, child_pointer(path, name), str(name))
        elif isinstance(value, (list, tuple)):
            for index, item in enumerate(value):
                visit(item, child_pointer(path, index))

    visit(operation, "")
    payload = operation.model_dump(mode="json", round_trip=True)
    restored = json.loads(json.dumps(payload, allow_nan=False))
    for pointer, value in values.items():
        set_pointer(restored, pointer, value)
    if type(operation).model_validate(restored, by_name=True) != operation:
        msg = "Concrete operation does not roundtrip through JSON"
        raise ValueError(msg)
    redactor = CommandRecorder(operation)
    redactor.add_sensitive_data(sensitive_values)
    redactor.add_sensitive_data(values)

    def redact_references(value: Any, path: str) -> None:
        if path in values:
            return
        if (
            isinstance(value, (str, int, float, bool))
            and redactor.sanitize_data(value) != value
        ):
            slots.append(ReplayReplacement(pointer=path))
        elif isinstance(value, dict):
            for key, item in value.items():
                if redactor.sanitize(str(key)) != str(key):
                    msg = "Sensitive configuration key cannot be restored safely"
                    raise ValueError(msg)
                redact_references(item, child_pointer(path, key))
        elif isinstance(value, list):
            for index, item in enumerate(value):
                redact_references(item, child_pointer(path, index))

    redact_references(payload, "")
    for slot in slots:
        set_pointer(payload, slot.pointer, None)
    return payload, slots


class ReplayRecordingFields(TypedDict):
    """Validated replay evidence passed to a curator's durable recorder."""

    replay_snapshot: ReplaySnapshot
    replay_of_execution_run_id: str | None


def replay_recording_fields(
    snapshot: ReplaySnapshot | None,
    associated_inputs: Sequence[ReplayAssociation],
) -> ReplayRecordingFields:
    """Freeze captured evidence and confirm its agreement with worker inputs."""
    snapshot = snapshot or ReplaySnapshot.unavailable("required_admission_unavailable")
    snapshot = ReplaySnapshot.model_validate_json(snapshot.model_dump_json())
    if snapshot.associated_complete and sorted(
        associated_inputs, key=lambda item: (item.primary_id, item.artifact_type)
    ) != sorted(
        snapshot.associated, key=lambda item: (item.primary_id, item.artifact_type)
    ):
        msg = "Runtime associations differ from the frozen replay snapshot"
        raise ValueError(msg)
    return {
        "replay_snapshot": snapshot,
        "replay_of_execution_run_id": (
            snapshot.diagnostic.source_execution_run_id if snapshot.diagnostic else None
        ),
    }


def verify_replay_worker(
    operation: OperationDefinition, snapshot: ReplaySnapshot
) -> None:
    """Verify selected replay code, then enable DEBUG logging in its worker."""
    if snapshot.diagnostic is None:
        return
    if operation_identity(type(operation)) != snapshot.diagnostic.selected_identity:
        msg = "Replay worker operation code differs from selected driver code"
        raise ArtisanError(
            code=ErrorCode.REPLAY_CODE_CHANGED,
            message=msg,
            error_type="config",
            recovery_hint="CHECK_INPUT",
        )
    logging.getLogger("artisan").setLevel(logging.DEBUG)
