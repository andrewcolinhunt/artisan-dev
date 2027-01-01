"""Optional delivery observations survive cleanup without granting acceptance."""

from __future__ import annotations

import sys
import time
from collections.abc import Callable, Iterator, Mapping
from concurrent.futures import CancelledError
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar, Literal

import pytest
from fixtures.commands import IdentityCommandEnvironment
from fixtures.public_environment import (
    MESSAGE,
    PUBLIC_RUNTIME_ENV,
    REDACTED_MESSAGE,
    RUNTIME_ENV,
)
from fsspec.implementations.local import LocalFileSystem
from pydantic import BaseModel

from artisan.composites import CompositeContext
from artisan.composites.base.compiled import CompiledPlan
from artisan.composites.base.compiler import compile_definition
from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.errors import ArtisanError
from artisan.execution.assignment import Assignment, execute_assignment
from artisan.execution.composition import ExecuteAdapter, PlanExecution
from artisan.execution.compute.prepared import PreparedExecuteRouter
from artisan.execution.exceptions import AssignmentExecutionError
from artisan.execution.invocation import ExecuteFailure
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.execution.recording import delivery_diagnostics as recording
from artisan.execution.recording.commands import CommandRecorder, current_recorder
from artisan.operations.base import OperationDefinition
from artisan.schemas import ArtifactResult, OutputSpec
from artisan.schemas.artifact.metric import MetricArtifact
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    AssignmentIdentity,
    DeliveryIdentity,
    StagedDelivery,
    SuccessfulDelivery,
)
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.operation_config.tool_spec import ToolSpec
from artisan.schemas.specs.input_models import PostprocessInput, PreprocessInput
from artisan.storage.io.retained_seal import (
    load_done_marker,
    stage_retained_result,
)
from artisan.utils.command_supervisor import CommandOwnershipError
from artisan.utils.command_supervisor import close_command_scope as close_owned_scope

_SECRET = "synthetic-private-value"


class _CommandMetric(OperationDefinition):
    """Run a real subprocess; the private value belongs only to diagnostics."""

    name = "delivery_command_metric"

    class OutputRole(StrEnum):
        metrics = "metrics"

    inputs: ClassVar = {}
    outputs: ClassVar = {
        "metrics": OutputSpec(artifact_type="metric", derives_from={"inputs": []})
    }
    tool: ToolSpec = ToolSpec(executable=sys.executable)

    class Params(BaseModel):
        """Choose a failure phase.

        Attributes:
            failure: Lifecycle phase that raises, or none for successful work.
        """

        failure: Literal["none", "preprocess", "execute", "postprocess"] = "none"

    params: Params = Params()

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        if self.params.failure == "preprocess":
            raise ValueError(_SECRET)
        return {}

    def execute_command(self, inputs: dict[str, Any]) -> list[str]:
        return [
            sys.executable,
            "-c",
            "import sys; print(sys.argv[1]); sys.exit(int(sys.argv[2]))",
            _SECRET,
            "1" if self.params.failure == "execute" else "0",
        ]

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        if self.params.failure == "postprocess":
            raise ValueError(_SECRET)
        result = ArtifactResult()
        result.add_artifact(
            "metrics", MetricArtifact.draft({"value": 1}, "metric.json"), sources={}
        )
        return result


class _SchedulerFailure(_CommandMetric):
    """Show scheduler numbers and a private value in a command and in the error."""

    name = "scheduler_failure"

    def execute_command(self, inputs: dict[str, Any]) -> list[str]:
        return [sys.executable, "-c", "import sys; print(sys.argv[1])", MESSAGE]

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        raise ValueError(MESSAGE)


class _TwoCalls(CompositeDefinition):
    name = "diagnostic_two_calls"
    inputs: ClassVar = {}

    class OutputRole(StrEnum):
        metrics = "metrics"

    outputs: ClassVar = {"metrics": OutputSpec(artifact_type="metric")}

    def compose(self, ctx: CompositeContext) -> None:
        ctx.call(_CommandMetric, name="discarded", inputs={})
        final = ctx.call(_CommandMetric, name="retained", inputs={})
        ctx.output("metrics", final.output("metrics"))


class _StructuredFailure(_CommandMetric):
    name = "structured_diagnostic_failure"

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        try:
            raise ValueError(_SECRET)
        except ValueError as cause:
            code = "synthetic_failure"
            raise ArtisanError(
                code,
                f"authored {_SECRET}",
                error_type="validation",
                field=f"params.{_SECRET}",
                suggestions=[_SECRET],
            ) from cause


class _NestedStructuredFailure(_TwoCalls):
    name = "nested_structured_diagnostic_failure"

    def compose(self, ctx: CompositeContext) -> None:
        child = ctx.call(_StructuredFailure, name="failure", inputs={})
        ctx.output("metrics", child.output("metrics"))


@dataclass(frozen=True)
class _DirectSoftware:
    """Exercise local lifecycle diagnostics without claiming provider qualification."""

    software_digest: str = "c" * 64
    software_cacheable: bool = True
    application_modules: tuple[str, ...] = ()

    def verify(self, plan: CompiledPlan) -> None:
        plan.instantiate()

    def create_adapter(
        self,
        assignment: Assignment,
        *,
        working_root: Path,
        runtime_env: Mapping[str, str],
        public_runtime_env: tuple[str, ...] = (),
    ) -> ExecuteAdapter:
        return lambda _operation, _path: PreparedExecuteRouter(
            None,
            pixi=Path("unused-test-launcher"),
            system_env=Path("/usr/bin/env"),
            runtime_env=runtime_env,
            command_environment=lambda _root: IdentityCommandEnvironment(
                env=runtime_env, public_env=public_runtime_env
            ),
        )


def _assignment(
    definition: type[OperationDefinition] | type[CompositeDefinition] = _CommandMetric,
    *,
    params: dict[str, Any] | None = None,
) -> Assignment:
    plan = compile_definition(definition, params=params or {})
    identity = AssignmentIdentity(step_run_id="a" * 32, unit_index=0)
    boundary = OccurrenceGraph(boundary_invocation=identity.assignment_id).project(
        {}, {}
    )
    return Assignment(
        AssignmentAttempt(
            assignment=identity,
            attempt=0,
            generation=0,
            recipe_digest=plan.recipe.digest,
            software_digest="c" * 64,
            input_context_digest=boundary.input_context_digest,
        ),
        plan,
        {},
    )


def _run(
    tmp_path: Path,
    sink: Callable[[DeliveryDiagnostics], None],
    *,
    assignment: Assignment | None = None,
    runtime_env: Mapping[str, str] | None = None,
    public_runtime_env: tuple[str, ...] = (),
) -> StagedDelivery:
    def seal(success: SuccessfulDelivery, result: PlanExecution) -> StagedDelivery:
        return stage_retained_result(
            str(tmp_path / "staging"),
            success,
            result.projection,
            result.retained_artifacts,
            pipeline_run_id="synthetic-pipeline",
            step_number=0,
            fs=LocalFileSystem(),
        )

    return execute_assignment(
        assignment or _assignment(),
        _DirectSoftware(),
        seal,
        working_root=tmp_path / "work",
        runtime_env=runtime_env or {"DIAGNOSTIC_VALUE": _SECRET},
        public_runtime_env=public_runtime_env,
        diagnostic_sink=sink,
    )


@pytest.mark.parametrize("composed", [False, True])
def test_delivery_captures_commands_before_cleanup_and_keeps_only_declared_outputs(
    tmp_path: Path, composed: bool
) -> None:
    captured: list[DeliveryDiagnostics] = []
    assignment = _assignment(_TwoCalls if composed else _CommandMetric)
    receipt = _run(
        tmp_path,
        captured.append,
        assignment=assignment,
    )
    assert len(captured) == 1
    diagnostic = captured[0]
    assert diagnostic.delivery == receipt.delivery
    assert diagnostic.outcome == "success"
    assert diagnostic.cleanup == "closed"
    assert diagnostic.omitted_invocations == 0
    assert _SECRET not in diagnostic.model_dump_json()
    assert len(diagnostic.invocations) == (2 if composed else 1)
    assert len({item.invocation_id for item in diagnostic.invocations}) == len(
        diagnostic.invocations
    )
    if composed:
        assert [item.call_path for item in diagnostic.invocations] == [
            ("discarded",),
            ("retained",),
        ]
    for item in diagnostic.invocations:
        assert item.succeeded
        assert set(item.timings) == {"setup", "preprocess", "execute", "postprocess"}
        assert item.duration_seconds >= 0
        assert item.tool_output is not None
        assert "<redacted>" in item.tool_output
        assert item.command_recording.status == "complete"
        assert len(item.command_recording.commands) == 1
        command = item.command_recording.commands[0]
        assert command.outcome == "succeeded"
        assert command.requested_argv[-2] == "<redacted>"
        assert not Path(command.cwd).exists()
    assert not list((tmp_path / "work").rglob("artisan-executor-*"))
    marker = load_done_marker(receipt.done_uri)
    assert marker.output_roles == ("metrics",)
    tables = {table.table_path: table for table in marker.tables}
    assert tables["artifacts/metrics"].row_count == 1
    assert tables["provenance/occurrences"].row_count == 1


@pytest.mark.parametrize("phase", ["preprocess", "postprocess"])
def test_delivery_failure_preserves_phase_redacts_secrets_and_never_seals(
    tmp_path: Path, phase: str
) -> None:
    captured: list[DeliveryDiagnostics] = []
    with pytest.raises(AssignmentExecutionError) as error:
        _run(
            tmp_path,
            captured.append,
            assignment=_assignment(params={"failure": phase}),
        )
    assert error.value.phase == phase
    diagnostic = captured[0]
    assert diagnostic.outcome == "science"
    assert error.value.delivery == diagnostic.delivery
    assert diagnostic.phase == phase
    assert diagnostic.cleanup == "closed"
    assert len(diagnostic.invocations) == 1
    assert not diagnostic.invocations[0].succeeded
    assert diagnostic.invocations[0].phase == phase
    assert _SECRET not in diagnostic.model_dump_json()
    assert _SECRET not in str(error.value)
    assert diagnostic.timestamp_start.utcoffset() is not None
    text = recording._failure_log(diagnostic).decode("utf-8")
    assert _SECRET not in text
    assert "<redacted>" in text
    assert diagnostic.delivery.delivery_id in text
    assert f"Phase: {phase}" in text
    assert not (tmp_path / "staging").exists()


def test_public_variables_leave_errors_logs_and_command_records_readable(
    tmp_path: Path,
) -> None:
    captured: list[DeliveryDiagnostics] = []
    with pytest.raises(AssignmentExecutionError) as error:
        _run(
            tmp_path,
            captured.append,
            assignment=_assignment(_SchedulerFailure),
            runtime_env=RUNTIME_ENV,
            public_runtime_env=PUBLIC_RUNTIME_ENV,
        )
    assert str(error.value).endswith(f"ValueError: {REDACTED_MESSAGE}")
    (diagnostic,) = captured
    (invocation,) = diagnostic.invocations
    assert invocation.error is not None
    assert invocation.error.endswith(f"ValueError: {REDACTED_MESSAGE}")
    assert invocation.tool_output is not None
    assert REDACTED_MESSAGE in invocation.tool_output
    (command,) = invocation.command_recording.commands
    assert command.requested_argv[-1] == REDACTED_MESSAGE
    assert command.required_environment == ["API_KEY"]
    log = recording._failure_log(diagnostic).decode()
    assert log.count("<redacted>") == log.count(REDACTED_MESSAGE)
    assert "xyz" not in log
    line = _SchedulerFailure.postprocess.__code__.co_firstlineno + 1
    assert f'File "{__file__}", line {line}, in postprocess' in log


def test_storage_options_hide_long_text_whatever_the_provider_calls_it() -> None:
    recorder = recording.DeliveryRecorder(
        sensitive_values=(),
        storage=StorageConfig(
            options={"account_key": "synthetic-key", "anon": True, "retries": 1},
            delta_options={"region": "us-1", "session": "synthetic-session"},
        ),
    )
    message = "synthetic-key synthetic-session True 1 us-1"
    assert recorder.redactor.sanitize(message) == "<redacted> <redacted> True 1 us-1"


@pytest.mark.parametrize("nested", [False, True])
def test_closed_structured_failure_preserves_cause_and_redacts_fields(
    tmp_path: Path, nested: bool
) -> None:
    captured: list[DeliveryDiagnostics] = []
    definition = _NestedStructuredFailure if nested else _StructuredFailure
    with pytest.raises(AssignmentExecutionError) as raised:
        _run(tmp_path, captured.append, assignment=_assignment(definition))
    diagnostic = captured[0]
    assert raised.value.delivery == diagnostic.delivery
    assert diagnostic.outcome == "science"
    assert diagnostic.cleanup == "closed"
    assert diagnostic.call_path == (("failure",) if nested else ())
    assert diagnostic.error_envelope is not None
    assert diagnostic.error_envelope["code"] == "synthetic_failure"
    assert diagnostic.error_envelope["cause"]["type"] == "ValueError"
    assert diagnostic.error_envelope["suggestions"] == ["<redacted>"]
    assert diagnostic.invocations[0].error_envelope == diagnostic.error_envelope
    assert _SECRET not in diagnostic.model_dump_json()
    assert _SECRET not in recording._failure_log(diagnostic).decode()


def test_later_sensitive_values_redact_structured_cause_and_suggestions() -> None:
    secret = "later-structured-private-value"
    envelope = ArtisanError(
        "synthetic_failure", secret, error_type="validation", suggestions=[secret]
    ).to_dict()
    envelope["cause"] = {"type": "ValueError", "message": secret, "traceback": secret}
    failure = AssignmentExecutionError("authored failure", error_envelope=envelope)
    recorder = recording.DeliveryRecorder(sensitive_values=())
    with (
        pytest.raises(AssignmentExecutionError),
        recorder.invocation(_CommandMetric(), "first", ("first",)) as observed,
    ):
        observed.cleanup = "closed"
        raise failure
    assert secret in recorder.invocations[0].model_dump_json()
    with recorder.invocation(_CommandMetric(), "second", ("second",)) as observed:
        observed.cleanup = "closed"
        commands = current_recorder()
        assert commands is not None
        commands.add_sensitive_data(secret)
    recorder.cleanup = "closed"
    diagnostic = recorder.finish(
        DeliveryIdentity.new(_assignment().attempt),
        started=time.perf_counter(),
        failure=failure,
    )
    assert secret not in diagnostic.model_dump_json()
    assert diagnostic.error_envelope["cause"]["message"] == "<redacted>"
    assert diagnostic.invocations[0].error_envelope["suggestions"] == ["<redacted>"]


@pytest.mark.parametrize("payload", ["ü" * 20_000, '\\"' * 20_000])
def test_oversized_structured_error_omits_only_envelope(payload: str) -> None:
    envelope = ArtisanError(
        "synthetic_failure", payload, error_type="validation"
    ).to_dict()
    failure = AssignmentExecutionError("ordinary failure", error_envelope=envelope)
    recorder = recording.DeliveryRecorder(sensitive_values=())
    with (
        pytest.raises(AssignmentExecutionError),
        recorder.invocation(_CommandMetric(), "child", ()) as observed,
    ):
        observed.cleanup = "closed"
        raise failure
    recorder.cleanup = "closed"
    diagnostic = recorder.finish(
        DeliveryIdentity.new(_assignment().attempt),
        started=time.perf_counter(),
        failure=failure,
    )
    assert diagnostic.error_envelope is None
    assert diagnostic.invocations[0].error_envelope is None
    assert "ordinary failure" in diagnostic.error
    assert b"ordinary failure" in recording._failure_log(diagnostic)
    assert diagnostic.omitted_invocations == 0
    encoded = diagnostic.model_dump()
    for invalid in ({"code": "missing-required-fields"}, envelope):
        with pytest.raises(ValueError):
            DeliveryDiagnostics.model_validate({**encoded, "error_envelope": invalid})


def test_unqualified_command_failure_does_not_claim_a_scientific_exit(
    tmp_path: Path,
) -> None:
    captured: list[DeliveryDiagnostics] = []
    with pytest.raises(ExecuteFailure):
        _run(
            tmp_path,
            captured.append,
            assignment=_assignment(params={"failure": "execute"}),
        )
    diagnostic = captured[0]
    assert diagnostic.outcome == "infrastructure"
    assert diagnostic.phase is None
    child = diagnostic.invocations[0]
    assert not child.succeeded
    assert child.command_recording.commands[0].outcome == "failed"
    assert child.command_recording.commands[0].returncode == 1
    assert _SECRET not in diagnostic.model_dump_json()


@pytest.mark.parametrize("science_failure", [False, True])
@pytest.mark.parametrize("logger_failure", [False, True])
def test_diagnostic_publication_failure_never_replaces_actual_result(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    science_failure: bool,
    logger_failure: bool,
) -> None:
    def fail(*args: object, **kwargs: object) -> None:
        raise OSError(_SECRET)

    if logger_failure:
        monkeypatch.setattr(recording._LOGGER, "warning", fail)
    assignment = _assignment(
        params={"failure": "preprocess" if science_failure else "none"}
    )
    if science_failure:
        with pytest.raises(AssignmentExecutionError) as error:
            _run(tmp_path, fail, assignment=assignment)
        assert error.value.phase == "preprocess"
        assert error.value.delivery is not None
        assert error.value.delivery.attempt == assignment.attempt
    else:
        assert (
            _run(tmp_path, fail, assignment=assignment).delivery.attempt
            == assignment.attempt
        )
    assert _SECRET not in caplog.text


@pytest.mark.parametrize("unknown", [False, True])
def test_unresolved_invocation_never_reads_mutable_tool_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, unknown: bool
) -> None:
    recorder = recording.DeliveryRecorder(sensitive_values=())
    log = tmp_path / "command.log"
    log.write_text("observed output")
    error = CommandOwnershipError() if unknown else CancelledError("cancelled")
    if unknown:

        def forbidden(*args: object, **kwargs: object) -> None:
            pytest.fail("Unresolved command ownership read mutable tool output")

        monkeypatch.setattr(recording, "_read_tool_output", forbidden)
    with (
        pytest.raises(type(error)),
        recorder.invocation(_CommandMetric(), "child", ("child",)) as observed,
    ):
        observed.log_path = str(log)
        observed.cleanup = "unknown" if unknown else "closed"
        raise error
    diagnostic = recorder.finish(
        DeliveryIdentity.new(_assignment().attempt),
        started=time.perf_counter(),
        failure=error,
    )
    assert diagnostic.outcome == ("ownership" if unknown else "cancelled")
    child = diagnostic.invocations[0]
    assert child.cleanup == ("unknown" if unknown else "closed")
    assert child.command_recording.status == ("unavailable" if unknown else "complete")
    assert child.tool_output == (None if unknown else "observed output")


def test_later_sensitive_values_redact_previous_child_output(tmp_path: Path) -> None:
    secret = "later-discovered-private-value"
    log = tmp_path / "command.log"
    log.write_text(secret)
    recorder = recording.DeliveryRecorder(sensitive_values=())
    with recorder.invocation(_CommandMetric(), "first", ("first",)) as observed:
        observed.log_path = str(log)
        observed.cleanup = "closed"
    assert recorder.invocations[0].tool_output == secret
    with recorder.invocation(_CommandMetric(), "second", ("second",)) as observed:
        observed.cleanup = "closed"
        commands = current_recorder()
        assert commands is not None
        commands.add_sensitive_data(secret)
    diagnostic = recorder.finish(
        DeliveryIdentity.new(_assignment().attempt),
        started=time.perf_counter(),
        failure=CancelledError("cancelled"),
    )
    assert secret not in diagnostic.model_dump_json()
    assert diagnostic.invocations[0].tool_output == "<redacted>"


def test_diagnostic_budget_reports_omitted_invocations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(recording, "MAX_DIAGNOSTIC_BYTES", 0)
    recorder = recording.DeliveryRecorder(sensitive_values=())
    with recorder.invocation(_CommandMetric(), "child", ()) as observed:
        observed.cleanup = "closed"
    assert recorder.invocations == []
    assert recorder.omitted == 1


def test_optional_collector_setup_failure_preserves_authored_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail(*args: object, **kwargs: object) -> None:
        msg = "collector setup"
        raise ValueError(msg)

    monkeypatch.setattr(recording, "configuration_recorder", fail)
    recorder = recording.DeliveryRecorder(sensitive_values=())
    with (
        pytest.raises(RuntimeError, match="original"),
        recorder.invocation(_CommandMetric(), "child", ()),
    ):
        msg = "original"
        raise RuntimeError(msg)
    assert recorder.omitted == 1
    assert current_recorder() is None


def test_authored_failure_with_unresolved_child_never_reads_logs_or_commands(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unknown(error: BaseException | None = None) -> bool:
        closed = close_owned_scope(error)
        return closed if error is None else False

    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("Unresolved child captured final mutable command evidence")

    monkeypatch.setattr("artisan.execution.executor.close_command_scope", unknown)
    monkeypatch.setattr("artisan.execution.assignment.close_command_scope", unknown)
    monkeypatch.setattr(recording, "_read_tool_output", forbidden)
    monkeypatch.setattr(CommandRecorder, "snapshot", forbidden)
    captured: list[DeliveryDiagnostics] = []
    with pytest.raises(CommandOwnershipError):
        _run(
            tmp_path,
            captured.append,
            assignment=_assignment(params={"failure": "preprocess"}),
        )
    diagnostic = captured[0]
    assert diagnostic.outcome == "ownership"
    assert diagnostic.phase == "preprocess"
    assert diagnostic.cleanup == "unknown"
    assert diagnostic.invocations[0].cleanup == "unknown"
    assert diagnostic.invocations[0].tool_output is None
    assert diagnostic.invocations[0].command_recording.status == "unavailable"


@pytest.mark.parametrize("cancelled", [False, True])
def test_unresolved_session_keeps_original_infrastructure_or_cancellation_outcome(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancelled: bool
) -> None:
    error = CancelledError("cancelled") if cancelled else ValueError("seal failure")

    def fail(*args: object, **kwargs: object) -> None:
        raise error

    def unknown(failure: BaseException | None = None) -> bool:
        closed = close_owned_scope(failure)
        return closed if failure is None else False

    monkeypatch.setattr(sys.modules[__name__], "stage_retained_result", fail)
    monkeypatch.setattr("artisan.execution.executor.close_command_scope", unknown)
    captured: list[DeliveryDiagnostics] = []
    with pytest.raises(type(error)) as caught:
        _run(tmp_path, captured.append)
    assert caught.value is error
    diagnostic = captured[0]
    assert diagnostic.outcome == ("cancelled" if cancelled else "infrastructure")
    assert diagnostic.cleanup == "unknown"
    assert diagnostic.invocations[0].cleanup == "closed"


@pytest.mark.parametrize("authored_failure", [False, True])
def test_collector_teardown_cannot_replace_authored_outcome(
    monkeypatch: pytest.MonkeyPatch, authored_failure: bool
) -> None:
    capture = recording.capture_commands

    @contextmanager
    def failing_capture(operation: OperationDefinition) -> Iterator[CommandRecorder]:
        with capture(operation) as commands:
            yield commands
        msg = "optional collector teardown"
        raise OSError(msg)

    monkeypatch.setattr(recording, "capture_commands", failing_capture)
    recorder = recording.DeliveryRecorder(sensitive_values=())
    expected = (
        pytest.raises(RuntimeError, match="authored")
        if authored_failure
        else nullcontext()
    )
    with expected, recorder.invocation(_CommandMetric(), "child", ()) as observed:
        observed.cleanup = "closed"
        if authored_failure:
            msg = "authored failure"
            raise RuntimeError(msg)
    assert recorder.omitted == 1
    assert recorder.invocations == []
    assert current_recorder() is None


def test_late_redaction_covers_whole_secrets_in_truncated_logs_and_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = tmp_path / "command.log"
    monkeypatch.setattr(
        recording,
        "_read_tool_output",
        lambda _: "[truncated]\npartial-line\nprivate-log-secret\nend",
    )
    monkeypatch.setattr(
        recording, "format_error", lambda _: "message private-error-secret tail"
    )
    monkeypatch.setattr(
        recording,
        "MAX_DIAGNOSTIC_MESSAGE",
        len("message private-error-secret") + len("\n[truncated]"),
    )
    recorder = recording.DeliveryRecorder(sensitive_values=())
    with (
        pytest.raises(RuntimeError),
        recorder.invocation(_CommandMetric(), "first", ()) as observed,
    ):
        observed.cleanup = "closed"
        observed.log_path = str(log)
        msg = "authored error"
        raise RuntimeError(msg)
    assert "private-log-secret" in recorder.invocations[0].tool_output
    assert "private-error-secret" in recorder.invocations[0].error
    with recorder.invocation(_CommandMetric(), "second", ()) as observed:
        observed.cleanup = "closed"
        commands = current_recorder()
        assert commands is not None
        commands.add_sensitive_data(("private-log-secret", "private-error-secret"))
    diagnostic = recorder.finish(
        DeliveryIdentity.new(_assignment().attempt),
        started=time.perf_counter(),
        failure=CancelledError("cancelled"),
    )
    encoded = diagnostic.model_dump_json()
    assert "private-log-secret" not in encoded
    assert "private-error-secret" not in encoded
    assert "[truncated]" in encoded


@pytest.mark.parametrize("science_failure", [False, True])
def test_execute_assignment_records_and_persists_observed_gpu_host(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    science_failure: bool,
) -> None:
    from artisan.execution.local_assignment import PreparedLocalBindings
    from artisan.execution.local_profile import LocalLauncherIdentity
    from artisan.schemas.execution.gpu import NativeGPUAllocation, ObservedGPUHost
    from artisan.schemas.execution.prepared_environment import (
        EnvironmentSource,
        PreparedNativeEnvironment,
    )
    from artisan.schemas.execution.worker_transport import (
        TRANSPORT_PACKAGES,
        DistributionMetadata,
        RuntimeCompatibility,
    )
    from artisan.storage.core.store_format import initialize_retained_store

    allocation = NativeGPUAllocation.model_validate(
        {
            "devices": ["GPU-00000000-0000-0000-0000-000000000001"],
            "driver": {
                "driver_version": "570.133.20",
                "device_models": ["NVIDIA A100-SXM4-80GB"],
            },
        }
    )
    pixi = tmp_path / "pixi"
    pixi.write_text("#!/bin/sh\n")
    pixi.chmod(0o755)
    workspace = tmp_path / "env"
    prefix = workspace / ".pixi/envs/default"
    prefix.mkdir(parents=True)
    worker = PreparedNativeEnvironment(
        source=EnvironmentSource(
            manifest_name="pixi.toml",
            name="default",
            selected_manifest_sha256="0" * 64,
            selected_lock_sha256="0" * 64,
        ),
        platform="linux-64",
        compatibility=RuntimeCompatibility(
            python_implementation="CPython",
            python_version="3.12.12",
            cache_tag="cpython-312",
            packages=tuple(
                DistributionMetadata(name=name, version="1")
                for name in sorted(TRANSPORT_PACKAGES)
            ),
        ),
        workspace=workspace,
        prefix=prefix,
    )
    bindings = PreparedLocalBindings(
        worker=worker,
        tools=(),
        pixi=pixi,
        system_env=Path("/usr/bin/env"),
        launcher=LocalLauncherIdentity("pixi 0.83.0", ("glibc", "2.35")),
        native_gpu=allocation,
    )
    monkeypatch.setattr(PreparedLocalBindings, "verify", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        PreparedLocalBindings,
        "adapter",
        lambda self, *_a, **_kw: PreparedExecuteRouter(
            None,
            pixi=pixi,
            system_env=Path("/usr/bin/env"),
            runtime_env={},
            command_environment=lambda _root: IdentityCommandEnvironment(),
            gpu=self.native_gpu,
        ),
    )

    base = _assignment(params={"failure": "preprocess" if science_failure else "none"})
    assignment = Assignment(
        base.attempt.model_copy(
            update={
                "software_digest": bindings.software_digest,
                "software_cacheable": bindings.software_cacheable,
            }
        ),
        base.plan,
        base.inputs,
    )
    captured: list[DeliveryDiagnostics] = []

    def seal(success: SuccessfulDelivery, result: PlanExecution) -> StagedDelivery:
        return stage_retained_result(
            str(tmp_path / "staging"),
            success,
            result.projection,
            result.retained_artifacts,
            pipeline_run_id="synthetic-pipeline",
            step_number=0,
            fs=LocalFileSystem(),
        )

    if science_failure:
        with pytest.raises(AssignmentExecutionError):
            execute_assignment(
                assignment,
                bindings,
                seal,
                working_root=tmp_path / "work",
                runtime_env={},
                diagnostic_sink=captured.append,
            )
    else:
        execute_assignment(
            assignment,
            bindings,
            seal,
            working_root=tmp_path / "work",
            runtime_env={},
            diagnostic_sink=captured.append,
        )

    assert len(captured) == 1
    diagnostic = captured[0]
    assert diagnostic.gpu_host == allocation.observed_host()
    assert isinstance(diagnostic.gpu_host, ObservedGPUHost)

    fs = LocalFileSystem()
    delta_root = str(tmp_path / "delta")
    initialize_retained_store(delta_root, fs)
    recording.publish_delivery_diagnostics(diagnostic, delta_root=delta_root, fs=fs)
    persisted = recording.read_delivery_diagnostics(
        diagnostic.delivery,
        delta_root=delta_root,
        fs=fs,
    )
    assert persisted == diagnostic


def test_execute_assignment_ignores_non_observed_gpu_host_attribute(
    tmp_path: Path,
) -> None:
    from unittest.mock import Mock

    class _MockAdapterSoftware(_DirectSoftware):
        def create_adapter(
            self,
            assignment: Assignment,
            *,
            working_root: Path,
            runtime_env: Mapping[str, str],
            public_runtime_env: tuple[str, ...] = (),
        ) -> ExecuteAdapter:
            router = super().create_adapter(
                assignment,
                working_root=working_root,
                runtime_env=runtime_env,
                public_runtime_env=public_runtime_env,
            )

            class _Adapter:
                observed_gpu_host = Mock()

                def __call__(
                    self, operation: OperationDefinition, path: tuple[str, ...]
                ) -> PreparedExecuteRouter:
                    return router(operation, path)

            return _Adapter()

    captured: list[DeliveryDiagnostics] = []

    def seal(success: SuccessfulDelivery, result: PlanExecution) -> StagedDelivery:
        return stage_retained_result(
            str(tmp_path / "staging"),
            success,
            result.projection,
            result.retained_artifacts,
            pipeline_run_id="synthetic-pipeline",
            step_number=0,
            fs=LocalFileSystem(),
        )

    execute_assignment(
        _assignment(),
        _MockAdapterSoftware(),
        seal,
        working_root=tmp_path / "work",
        runtime_env={},
        diagnostic_sink=captured.append,
    )
    assert len(captured) == 1
    assert captured[0].gpu_host is None


class _StderrDiagnosticMetric(_CommandMetric):
    """Emit sensitive and diagnostic output exclusively on stderr with exit 0."""

    name = "delivery_stderr_diagnostic_metric"

    class Params(BaseModel):
        """Control stderr payload size for truncation testing.

        Attributes:
            failure: Lifecycle phase that raises, or none for successful work.
            tail_padding: Number of trailing padding characters between lines.
        """

        failure: Literal["none", "preprocess", "execute", "postprocess"] = "none"
        tail_padding: int = 0

    params: Params = Params()

    def execute_command(self, inputs: dict[str, Any]) -> list[str]:
        script = (
            "import sys; "
            "secret = sys.argv[1]; "
            "pad = 'b' * int(sys.argv[2]); "
            "sys.stderr.write("
            "'head\\n' + secret + '\\n' + pad + '\\n' + secret + '\\nstderr-diagnostic-marker\\n'"
            ")"
        )
        return [
            sys.executable,
            "-c",
            script,
            _SECRET,
            str(self.params.tail_padding),
        ]


def test_delivery_captures_exit_zero_stderr_truncates_redacts_and_omits_from_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from fixtures.candidate_outputs import prepare_scientific, publish_prepared_step
    from fixtures.retained_acceptance import commit_receipt
    from fixtures.retained_results import retained_case

    from artisan.execution.recording import tool_output as tool_output_mod
    from artisan.schemas.execution.storage_config import StorageConfig
    from artisan.storage.core.artifact_store import ArtifactStore
    from artisan.storage.io.retained_store import create_retained_store
    from artisan.storage.publication import export_publication

    # Normal exit-0 stderr capture with redaction.
    captured: list[DeliveryDiagnostics] = []
    _run(
        tmp_path / "normal",
        captured.append,
        assignment=_assignment(_StderrDiagnosticMetric),
    )
    diagnostic = captured[0]
    assert diagnostic.outcome == "success"
    assert diagnostic.invocations[0].succeeded
    output = diagnostic.invocations[0].tool_output
    assert output is not None
    assert "stderr-diagnostic-marker" in output
    assert "<redacted>" in output
    assert _SECRET not in diagnostic.model_dump_json()

    # Truncation boundary on stderr: cap tool output so the first _SECRET
    # spans the truncation cut while the second _SECRET stays in the tail.
    tail_padding = 70
    tail_after_first_secret = (
        1 + tail_padding + 1 + len(_SECRET) + len("\nstderr-diagnostic-marker\n")
    )
    cap = tail_after_first_secret + len(_SECRET) // 2
    monkeypatch.setattr(tool_output_mod, "_MAX_TOOL_OUTPUT_CHARS", cap)
    truncated_captured: list[DeliveryDiagnostics] = []
    _run(
        tmp_path / "truncated",
        truncated_captured.append,
        assignment=_assignment(
            _StderrDiagnosticMetric,
            params={"tail_padding": tail_padding},
        ),
    )
    truncated_diag = truncated_captured[0]
    truncated_output = truncated_diag.invocations[0].tool_output
    assert truncated_output is not None
    assert truncated_output.startswith("[truncated]\n")
    assert "stderr-diagnostic-marker" in truncated_output
    assert "<redacted>" in truncated_output
    assert _SECRET not in truncated_diag.model_dump_json()
    assert "private-value" not in truncated_diag.model_dump_json()
    assert len(truncated_output) <= cap + len("[truncated]\n")

    # PublicationExport omits _artisan/diagnostics/ including captured stderr.
    committer = create_retained_store(
        str(tmp_path / "pub_store"),
        str(tmp_path / "pub_files"),
        fs=StorageConfig().filesystem(),
    )
    case = retained_case(tmp_path / "case", kind="metric")
    results, admitted, receipts = prepare_scientific(committer, case)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, admitted)
    recording.publish_delivery_diagnostics(
        diagnostic, delta_root=committer.delta_root, fs=LocalFileSystem()
    )
    publication = export_publication(
        ArtifactStore(committer.delta_root, files_root=committer.files_root),
        tmp_path / "pub_bundle",
        redact=(),
    )
    exported_bytes = b"".join(
        path.read_bytes() for path in publication.directory.rglob("*") if path.is_file()
    )
    assert b"stderr-diagnostic-marker" not in exported_bytes
    assert not (publication.directory / "_artisan" / "diagnostics").exists()


def test_interrupted_command_retains_prior_stdout_and_stderr_in_closed_diagnostics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from artisan.utils.command_supervisor import ManagedProcess
    from artisan.utils.external_tools import run_command

    log = tmp_path / "tool_output.log"
    original_communicate = ManagedProcess.communicate
    triggered = False

    def cancel_once_logged(
        self: ManagedProcess,
        on_line: Any = None,
        *,
        decode_errors: str = "strict",
    ) -> tuple[str, str]:
        def wrapped_line(line: str) -> None:
            nonlocal triggered
            if on_line is not None:
                on_line(line)
            if not triggered and log.exists():
                text = log.read_text()
                if "before-cancel-out\n" in text and "before-cancel-err\n" in text:
                    triggered = True
                    msg = "cancelled mid-command"
                    raise CancelledError(msg)

        return original_communicate(
            self,
            wrapped_line,
            decode_errors=decode_errors,  # type: ignore[arg-type]
        )

    monkeypatch.setattr(ManagedProcess, "communicate", cancel_once_logged)
    recorder = recording.DeliveryRecorder(sensitive_values=())
    command = [
        sys.executable,
        "-c",
        (
            "import sys, time; "
            "sys.stdout.write('before-cancel-out\\n'); sys.stdout.flush(); "
            "sys.stderr.write('before-cancel-err\\n'); sys.stderr.flush(); "
            "time.sleep(10)"
        ),
    ]
    with (
        pytest.raises(CancelledError) as caught,
        recorder.invocation(_CommandMetric(), "interrupted", ()) as observed,
    ):
        observed.log_path = str(log)
        try:
            run_command(
                IdentityCommandEnvironment(),
                command,
                stream_output=False,
                log_path=str(log),
                log_mode="a",
            )
        finally:
            observed.cleanup = "closed"

    recorder.cleanup = "closed"
    diagnostic = recorder.finish(
        DeliveryIdentity.new(_assignment().attempt),
        started=time.perf_counter(),
        failure=caught.value,
    )
    assert diagnostic.outcome == "cancelled"
    assert diagnostic.cleanup == "closed"
    output = diagnostic.invocations[0].tool_output
    assert output is not None
    assert "before-cancel-out" in output
    assert "before-cancel-err" in output


def test_delivery_diagnostics_serializes_none_execution_resources_and_round_trips() -> (
    None
):
    from artisan.schemas.execution.delivery_diagnostics import (
        DeliveryDiagnostics,
        ExecutionResourcesObservation,
    )
    from artisan.utils.hashing import canonical_json_bytes

    delivery = DeliveryIdentity.new(_assignment().attempt)
    recorder = recording.DeliveryRecorder(sensitive_values=())
    recorder.cleanup = "closed"
    without_resources = recorder.finish(
        delivery,
        started=time.perf_counter(),
        failure=RuntimeError("boom"),
    )
    dumped = without_resources.model_dump(mode="json")
    assert dumped["execution_resources"] is None
    encoded = canonical_json_bytes(dumped)
    restored = DeliveryDiagnostics.model_validate_json(encoded)
    assert canonical_json_bytes(restored.model_dump(mode="json")) == encoded

    resources = ExecutionResourcesObservation(
        provider="modal",
        milli_cpu=2000,
        memory_mb=8192,
        gpu_count=1,
        gpu_type="A100-80GB",
        timeout_seconds=1800,
        image_id="im-Abc123",
    )
    recorder_with = recording.DeliveryRecorder(
        sensitive_values=(), execution_resources=resources
    )
    recorder_with.cleanup = "closed"
    with_resources = recorder_with.finish(
        delivery,
        started=time.perf_counter(),
        failure=RuntimeError("boom"),
    )
    dumped_with = with_resources.model_dump(mode="json")
    assert dumped_with["execution_resources"]["gpu_type"] == "A100-80GB"
    encoded_with = canonical_json_bytes(dumped_with)
    restored_with = DeliveryDiagnostics.model_validate_json(encoded_with)
    assert restored_with.execution_resources == resources
    assert canonical_json_bytes(restored_with.model_dump(mode="json")) == encoded_with


def test_execute_assignment_records_in_process_callbacks_in_delivery_diagnostics(
    tmp_path: Path,
) -> None:
    from dataclasses import dataclass
    from enum import StrEnum

    from fixtures.configured_operations import Scale
    from fsspec.implementations.local import LocalFileSystem

    from artisan.composites.base.called_operations import CalledOperation
    from artisan.composites.base.compiler import compile_definition
    from artisan.execution.call import run_operation
    from artisan.execution.callback_router import CallbackRouter
    from artisan.execution.compute.prepared import PreparedExecuteRouter
    from artisan.execution.environments.observed_worker import observe_current_worker
    from artisan.execution.lineage.graph import OccurrenceGraph
    from artisan.schemas.artifact.metric import MetricArtifact
    from artisan.schemas.execution.called_operations import InProcessCalledOperation
    from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES
    from artisan.schemas.specs.input_models import ExecuteInput
    from artisan.schemas.specs.output_spec import OutputSpec
    from artisan.storage.io.retained_seal import stage_retained_result

    class _CallingParent(OperationDefinition):
        name = "calling_parent_for_callback_diagnostics"

        class OutputRole(StrEnum):
            metrics = "metrics"

        inputs: ClassVar = {}
        outputs: ClassVar = {
            "metrics": OutputSpec(artifact_type="metric", derives_from={"inputs": []})
        }

        def execute_function(self, inputs: ExecuteInput) -> dict[str, int]:
            del inputs
            first = run_operation(Scale, selection_key="scale", params={"value": 3})
            second = run_operation(Scale, selection_key="scale", params={"value": 5})
            return {
                "total": (
                    first.artifacts["metrics"][0].values["value"]
                    + second.artifacts["metrics"][0].values["value"]
                )
            }

        def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
            result = ArtifactResult()
            result.add_artifact(
                "metrics",
                MetricArtifact.draft(
                    {"value": inputs.memory_outputs["total"][0]}, "total.json"
                ),
                sources={},
            )
            return result

    @dataclass(frozen=True)
    class _CallbackSoftware(_DirectSoftware):
        def create_adapter(
            self,
            assignment: Assignment,
            *,
            working_root: Path,
            runtime_env: Mapping[str, str],
            public_runtime_env: tuple[str, ...] = (),
        ) -> ExecuteAdapter:
            worker = observe_current_worker(TRANSPORT_PACKAGES)
            router = CallbackRouter(
                prepared={
                    item.contract.key: InProcessCalledOperation(contract=item.contract)
                    for item in assignment.plan.called_operations
                },
                in_process_targets={
                    item.contract.key: item
                    for item in assignment.plan.called_operations
                },
                worker_target=worker,
                pixi=Path("/bin/true"),
                system_env=Path("/usr/bin/env"),
                runtime_env=runtime_env,
                working_root=working_root,
                step_number=assignment.step_number,
            )

            class _Adapter:
                callback_router = router

                def __call__(
                    self, _operation: OperationDefinition, _path: tuple[str, ...]
                ) -> PreparedExecuteRouter:
                    return PreparedExecuteRouter(
                        None,
                        pixi=Path("/bin/true"),
                        system_env=Path("/usr/bin/env"),
                        runtime_env=runtime_env,
                        callback_router=router,
                    )

            return _Adapter()

    try:
        plan = compile_definition(
            _CallingParent,
            called_operations={"scale": CalledOperation(Scale, {"factor": 2})},
        )
        identity = AssignmentIdentity(step_run_id="e" * 32, unit_index=0)
        boundary = OccurrenceGraph(boundary_invocation=identity.assignment_id).project(
            {}, {}
        )
        assignment = Assignment(
            AssignmentAttempt(
                assignment=identity,
                attempt=0,
                generation=0,
                recipe_digest=plan.recipe.digest,
                software_digest="c" * 64,
                input_context_digest=boundary.input_context_digest,
            ),
            plan,
            {},
        )
        captured: list[DeliveryDiagnostics] = []

        def seal(success: SuccessfulDelivery, result: PlanExecution) -> StagedDelivery:
            return stage_retained_result(
                str(tmp_path / "staging"),
                success,
                result.projection,
                result.retained_artifacts,
                pipeline_run_id="synthetic-pipeline",
                step_number=0,
                fs=LocalFileSystem(),
            )

        execute_assignment(
            assignment,
            _CallbackSoftware(),
            seal,
            working_root=tmp_path / "work",
            runtime_env={},
            diagnostic_sink=captured.append,
        )
        assert len(captured) == 1
        diag = captured[0]
        assert diag.outcome == "success"
        assert len(diag.invocations) == 1
        assert len(diag.callbacks) == 2
        assert [cb.selection_key for cb in diag.callbacks] == ["scale", "scale"]
        assert [cb.operation_name for cb in diag.callbacks] == [Scale.name, Scale.name]
        assert all(cb.succeeded for cb in diag.callbacks)
        assert all("execute" in cb.timings for cb in diag.callbacks)
    finally:
        OperationDefinition._registry.pop(_CallingParent.name, None)
