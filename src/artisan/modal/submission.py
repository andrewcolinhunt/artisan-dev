"""Prepare exact admitted calls without giving the SDK scientific authority."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import cast

from artisan.modal.software import ModalSoftware
from artisan.modal.transport import ModalCall
from artisan.orchestration.runner_api import (
    AdmittedAssignment,
    AssignmentDispatch,
    AssignmentReplyContext,
    WorkerExecutionContext,
    execute_staged_assignment,
    overlay_package_versions,
    serialize_worker_call,
    strip_isolated_called_operations,
)
from artisan.utils.configuration_secrets import sensitive_environment


def _require_local_root(path: object, label: str) -> None:
    if not isinstance(path, Path) or not path.is_absolute() or ".." in path.parts:
        message = f"Modal {label} must be an explicit normalized absolute local path"
        raise ValueError(message)


def validate_dispatch(dispatch: AssignmentDispatch, software: ModalSoftware) -> None:
    """Require local normalized dispatch roots and matching application modules."""
    if not isinstance(cast(object, dispatch), AssignmentDispatch):
        message = "Modal assignments require a local AssignmentDispatch"
        raise TypeError(message)
    _require_local_root(dispatch.admissions_root, "admissions root")
    _require_local_root(dispatch.files_root, "files root")
    _require_local_root(dispatch.staging_root, "staging root")
    _require_local_root(dispatch.working_root, "working root")
    if dispatch.application_modules != software.application_modules:
        message = "Modal dispatch differs from the qualified application initializers"
        raise ValueError(message)


def sensitive_values(
    dispatch: AssignmentDispatch | WorkerExecutionContext,
) -> tuple[str, ...]:
    """Capture explicit injected runtime values before writing any worker reply."""
    return tuple(
        sensitive_environment(
            dispatch.runtime_env, dispatch.public_runtime_env
        ).values()
    )


def prepare_call(
    admitted: AdmittedAssignment,
    software: ModalSoftware,
    context: WorkerExecutionContext,
    *,
    sensitive: tuple[str, ...] = (),
) -> ModalCall:
    """Serialize one admitted store-blind assignment for Modal invocation."""
    if not isinstance(cast(object, admitted), AdmittedAssignment):
        message = "Modal execution requires an admitted assignment"
        raise TypeError(message)
    if (
        admitted.attempt.software_digest != software.software_digest
        or admitted.attempt.software_cacheable != software.software_cacheable
    ):
        message = "Modal assignment differs from its admitted software"
        raise ValueError(message)
    if context.application_modules != software.application_modules:
        message = "Modal execution context differs from the qualified application initializers"
        raise ValueError(message)
    stripped = replace(
        admitted,
        plan=strip_isolated_called_operations(
            admitted.plan, software.local.called_operations
        ),
    )
    prepared = serialize_worker_call(
        execute_staged_assignment,
        compatibility=software.compatibility,
        args=(stripped, software, context),
        application_modules=software.application_modules,
        overlay_packages=overlay_package_versions(software.local.worker),
    )
    redacted = tuple(dict.fromkeys((*sensitive, *sensitive_values(context))))
    reply_context = AssignmentReplyContext(
        attempt=admitted.attempt,
        payload_sha256=prepared.header.payload_sha256,
        sensitive_values=redacted,
    )
    return ModalCall(
        function=software.function,
        runtime=software.image.startup.runtime,
        header=prepared.header,
        payload=prepared.payload,
        reply_context=reply_context.model_dump_json().encode(),
        preserve_working=context.preserve_working,
    )
