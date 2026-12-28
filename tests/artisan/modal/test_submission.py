"""Dispatch validation and store-blind call serialization stay strictly typed."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from artisan.modal import submission
from artisan.modal.bindings import PreparedModalImage
from artisan.modal.image_store import ImageSelection
from artisan.modal.resolution import bind_software
from artisan.modal.submission import prepare_call, sensitive_values, validate_dispatch
from artisan.operations.examples.data_transformer import DataTransformer
from artisan.orchestration.runner_api import (
    AdmittedAssignment,
    AssignmentAttempt,
    AssignmentDispatch,
    AssignmentReplyContext,
    Environment,
    PipelineDispatch,
    RunnerResources,
    StorageConfig,
    WorkerExecutionContext,
    WorkerTransportHeader,
    compile_definition,
    execute_staged_assignment,
)


def local_dispatch(root: Path) -> AssignmentDispatch:
    return AssignmentDispatch(
        admissions_root=root / "admissions",
        files_root=root / "files",
        staging_root=root / "staging",
        working_root=root / "work",
        runtime_env={"TOKEN": "synthetic-runtime-value", "REGION": "us-1"},
        public_runtime_env=("REGION",),
        preserve_working=True,
    )


def test_validate_dispatch_accepts_local_roots_and_rejects_mismatches(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
) -> None:
    image, _, _ = prepared
    plan = compile_definition(DataTransformer)
    software = bind_software(
        plan,
        ImageSelection(image, {}),
        image.startup.worker.compatibility,
        RunnerResources(cpus=1, memory_gb=1, gpus=0),
        (),
    )
    valid = local_dispatch(tmp_path)
    validate_dispatch(valid, software)
    assert sensitive_values(valid) == ("synthetic-runtime-value",)

    wrong_modules = replace(valid, application_modules=("other_app",))
    with pytest.raises(ValueError, match="qualified application initializers"):
        validate_dispatch(wrong_modules, software)

    pipeline_dispatch = PipelineDispatch(
        delta_root=str(tmp_path / "delta"),
        files_root=str(tmp_path / "files"),
        staging_root=str(tmp_path / "staging"),
        storage=StorageConfig(),
        working_root=tmp_path / "work",
    )
    with pytest.raises(TypeError, match="AssignmentDispatch"):
        validate_dispatch(pipeline_dispatch, software)  # type: ignore[arg-type]

    non_local = SimpleNamespace(
        admissions_root="s3://bucket/admissions",
        files_root=tmp_path / "files",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
        application_modules=(),
    )
    with pytest.raises(TypeError, match="AssignmentDispatch"):
        validate_dispatch(non_local, software)  # type: ignore[arg-type]


def test_prepare_call_serializes_execute_staged_assignment_and_redacts_secrets(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    image, _, _ = prepared
    plan = compile_definition(DataTransformer)
    software = bind_software(
        plan,
        ImageSelection(image, {}),
        image.startup.worker.compatibility,
        RunnerResources(cpus=1, memory_gb=1, gpus=0),
        (),
    )
    context = WorkerExecutionContext(
        admission_dir=tmp_path / "unit/inputs",
        carriers_root=tmp_path / "unit/files",
        output_staging_root=tmp_path / "unit/staged",
        working_root=tmp_path / "unit/work",
        runtime_env={"TOKEN": "synthetic-runtime-value", "REGION": "us-1"},
        public_runtime_env=("REGION",),
        application_modules=(),
        preserve_working=True,
    )
    attempt = AssignmentAttempt.model_validate(
        {
            "assignment": {"step_run_id": "1" * 32, "unit_index": 0},
            "attempt": 0,
            "generation": 0,
            "recipe_digest": plan.recipe.digest,
            "software_digest": software.software_digest,
            "input_context_digest": "2" * 32,
        }
    )
    admitted = AdmittedAssignment(plan, {"attempt": attempt, "record_digest": "3" * 32})
    payload = b"opaque qualified live envelope"
    header = WorkerTransportHeader(
        compatibility=software.compatibility,
        payload_sha256=hashlib.sha256(payload).hexdigest(),
    )
    serialize = Mock(return_value=SimpleNamespace(header=header, payload=payload))
    monkeypatch.setattr(submission, "serialize_worker_call", serialize)

    request = prepare_call(
        admitted,
        software,
        context,
        sensitive=("extra-sensitive-value",),
    )
    assert request.preserve_working is True
    assert serialize.call_args.args == (execute_staged_assignment,)
    assert serialize.call_args.kwargs["args"] == (admitted, software, context)
    assert "kwargs" not in serialize.call_args.kwargs
    assert (
        serialize.call_args.kwargs["application_modules"]
        == software.application_modules
    )

    reply_context = AssignmentReplyContext.model_validate_json(request.reply_context)
    reply_context.verify(header)
    assert set(reply_context.sensitive_values) == {
        "extra-sensitive-value",
        "synthetic-runtime-value",
    }

    changed = replace(
        admitted,
        admission=admitted.admission.model_copy(
            update={"attempt": attempt.model_copy(update={"software_digest": "0" * 64})}
        ),
    )
    serialize.reset_mock()
    with pytest.raises(ValueError, match="admitted software"):
        prepare_call(changed, software, context)
    serialize.assert_not_called()
