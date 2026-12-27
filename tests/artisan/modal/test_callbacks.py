"""Tests for Modal remote callback worker, dispatcher, volume transfer, and entrypoint."""

from __future__ import annotations

import ast
import threading
from enum import StrEnum
from pathlib import Path
from typing import ClassVar
from unittest.mock import Mock

import pytest
from conftest import InMemoryVolume
from fixtures.public_environment import (
    MESSAGE,
    PUBLIC_RUNTIME_ENV,
    REDACTED_MESSAGE,
    RUNTIME_ENV,
)

from artisan.composites import CompositeContext, CompositeDefinition
from artisan.composites.base.compiler import compile_definition
from artisan.execution import CalledOperation
from artisan.execution.callback_wire import (
    hydrate_response_to_result,
    serialize_inputs_to_wire,
)
from artisan.execution.environments.called_operations import seal_callee_payload
from artisan.execution.environments.observed_worker import observe_current_worker
from artisan.modal import _worker_entrypoint, callbacks
from artisan.modal.bindings import (
    PIXI,
    ModalFunctionRuntime,
    PreparedModalImage,
    RemoteModalCalledOperation,
)
from artisan.modal.callbacks import (
    RemoteModalCallbackDispatcher,
    invoke_callback,
    modal_callback_transfer_scope,
)
from artisan.modal.volumes import ModalVolumeMount
from artisan.operations.base import OperationDefinition
from artisan.operations.examples import DataGenerator
from artisan.orchestration.runner_api import (
    CommandOwnershipError,
    Environment,
    PreparedLocalBindings,
)
from artisan.schemas import (
    ArtifactResult,
    InputSpec,
    MetricArtifact,
    OutputSpec,
)
from artisan.schemas.execution.callback_wire import CalleeInvocationRequest
from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)


class ZeroBlobCallee(OperationDefinition):
    name = "modal_zero_blob_callee"
    inputs: ClassVar = {}
    outputs: ClassVar = {}

    def execute_function(self, inputs: ExecuteInput) -> dict[str, int]:
        return {"answer": 42}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        return ArtifactResult(artifacts={}, lineage={})


class MetricEchoCallee(OperationDefinition):
    name = "modal_metric_echo_callee"

    class InputRole(StrEnum):
        item = "item"

    class OutputRole(StrEnum):
        out = "out"

    inputs: ClassVar = {"item": InputSpec(artifact_type="metric", required=True)}
    outputs: ClassVar = {
        "out": OutputSpec(artifact_type="metric", derives_from={"inputs": ["item"]})
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, object]:
        return {}

    def execute_function(self, inputs: ExecuteInput) -> dict[str, object]:
        return {}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        src = inputs.input_artifacts["item"][0]
        assert src.artifact_id is not None
        val = src.values["v"] if "v" in src.values else src.values["doubled"]
        out = MetricArtifact.draft(
            {"doubled": val * 2},
            "doubled",
        )
        res = ArtifactResult()
        res.add_artifact("out", out, sources={"item": [src.artifact_id]})
        return res


class CompositeCallee(CompositeDefinition):
    name = "modal_composite_callee"

    class InputRole(StrEnum):
        item = "item"

    class OutputRole(StrEnum):
        out = "out"

    inputs: ClassVar = {"item": InputSpec(artifact_type="metric", required=True)}
    outputs: ClassVar = {"out": OutputSpec(artifact_type="metric")}

    def compose(self, ctx: CompositeContext) -> None:
        first = ctx.call(
            MetricEchoCallee, name="first", inputs={"item": ctx.input("item")}
        )
        second = ctx.call(
            MetricEchoCallee, name="second", inputs={"item": first.output("out")}
        )
        ctx.output("out", second.output("out"))


def _make_remote_callee(
    image: PreparedModalImage,
    called_op: CalledOperation,
    *,
    key: str = "cb",
    external_files: dict[str, object] | None = None,
    volumes: tuple[ModalVolumeMount, ...] = (),
) -> RemoteModalCalledOperation:
    plan = compile_definition(DataGenerator, called_operations={key: called_op})
    captured = plan.called_operations[0]
    worker = observe_current_worker(TRANSPORT_PACKAGES)
    callee_bindings = PreparedLocalBindings(
        worker=worker,
        tools=(),
        pixi=PIXI,
        system_env=Path("/usr/bin/env"),
        launcher=None,
        external_files=external_files or {},  # type: ignore[arg-type]
    )
    sealed = seal_callee_payload(
        captured,
        callee_bindings,
        compatibility=worker.compatibility,
    )
    profile = ModalFunctionRuntime(
        image_id=image.image_id,
        milli_cpu=1000,
        memory_mb=1024,
        gpu_count=0,
        gpu_type="",
        max_inputs=1,
        timeout_seconds=60,
        volumes=volumes,
    )
    return RemoteModalCalledOperation(
        contract=captured.contract,
        app_name="sample-cb-" + "a" * 20,
        image_digest=image.digest,
        base_image=image.base_image,
        builder_version=image.builder_version,
        function=profile,
        runtime=image.startup.runtime,
        callee_software_digest=callee_bindings.scientific_software_digest(),
        callee_payload=sealed,
    )


def test_modal_resolution_has_zero_direct_called_operations_imports() -> None:
    path = Path(__file__).resolve().parents[3] / "src/artisan/modal/resolution.py"
    tree = ast.parse(path.read_text())
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            assert all(
                "artisan.composites.base.called_operations" not in alias.name
                for alias in node.names
            )
        elif isinstance(node, ast.ImportFrom) and node.module:
            assert "artisan.composites.base.called_operations" not in node.module


def test_worker_entrypoint_unconditionally_strips_callback_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import json

    monkeypatch.setattr(
        _worker_entrypoint,
        "_activated_bytes",
        lambda _cfg, _orig: json.dumps(
            {
                "PATH": "/opt/bin",
                "ARTISAN_CALLBACK_SOCKET": "/tmp/from-activation.sock",
                "ARTISAN_CALLBACK_TOKEN": "tok-activation",
                "ARTISAN_CALLBACK_DIR": "/tmp/from-activation",
            }
        ).encode(),
    )
    env = _worker_entrypoint._environment(
        {},
        {
            "MODAL_TASK_ID": "ta-1234",
            "ARTISAN_CALLBACK_SOCKET": "/tmp/from-original.sock",
            "ARTISAN_CALLBACK_TOKEN": "tok-original",
            "ARTISAN_CALLBACK_DIR": "/tmp/from-original",
        },
    )
    assert env["MODAL_TASK_ID"] == "ta-1234"
    assert "ARTISAN_CALLBACK_SOCKET" not in env
    assert "ARTISAN_CALLBACK_TOKEN" not in env
    assert "ARTISAN_CALLBACK_DIR" not in env


def test_remote_modal_callback_roundtrip_over_shared_transfer_volume_and_composite(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    image, _, _ = prepared
    volume = InMemoryVolume("vo-shared-unit-vol")
    monkeypatch.setattr(callbacks, "_lease", threading.Lock())
    monkeypatch.setattr(callbacks, "CALLBACK_WORKING_ROOT", tmp_path / "c2-work")
    monkeypatch.setattr(callbacks, "_open_transfer_volume", lambda _vid: volume)
    monkeypatch.setattr(callbacks, "verify_worker_activation", lambda: None)
    monkeypatch.setattr(callbacks, "verify_modal_runtime", lambda _r: None)
    monkeypatch.setattr(callbacks, "verify_modal_function", lambda _f: None)
    monkeypatch.setattr(callbacks, "try_capture_modal_task_id", lambda _r: "ta-callee1")

    remote_callee = _make_remote_callee(
        image, CalledOperation(CompositeCallee), key="double_twice"
    )

    class _FakeModalCall:
        def __init__(self, payload: bytes) -> None:
            self._payload = payload
            self.cancelled_args: list[bool] = []

        def get(self) -> bytes:
            return invoke_callback(self._payload)

        def cancel(self, *, terminate_containers: bool = False) -> None:
            self.cancelled_args.append(terminate_containers)

    class _FakeModalFn:
        def spawn(self, payload: bytes) -> _FakeModalCall:
            return _FakeModalCall(payload)

    monkeypatch.setattr(callbacks, "_lookup_modal_cls", lambda _callee: _FakeModalFn())

    dispatcher = RemoteModalCallbackDispatcher((remote_callee,))
    call_dir = tmp_path / "c1-call"
    call_dir.mkdir()
    src = MetricArtifact.draft({"v": 5}, "in_m").finalize()
    wire_in, wire_assocs, wire_refs = serialize_inputs_to_wire(
        {"item": [src]}, call_dir=call_dir
    )
    req = CalleeInvocationRequest(
        call_id="call-abc",
        selection_key="double_twice",
        inputs=wire_in,
        associations=wire_assocs,
        config_references=wire_refs,
        step_number=4,
    )
    with modal_callback_transfer_scope(
        volume_id="vo-shared-unit-vol", prefix="/callbacks/unit-0"
    ):
        response = dispatcher.invoke(
            "double_twice", req, call_dir=call_dir, cancel_callback=lambda _h: None
        )

    result = hydrate_response_to_result(response, call_dir=call_dir)
    out_metric = result.artifacts["out"][0]
    assert isinstance(out_metric, MetricArtifact)
    # CompositeCallee ran MetricEchoCallee twice: 5 * 2 * 2 = 20!
    assert out_metric.values == {"doubled": 20}
    assert out_metric.origin_step_number == 4
    # Transfer volume prefix cleaned up per call.
    assert ("/callbacks/unit-0/call-abc", True) in volume.removed_paths
    assert volume.files == {}


def test_zero_blob_remote_callback_makes_zero_volume_calls(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    image, _, _ = prepared
    open_vol = Mock(side_effect=AssertionError("Volume should not be opened"))
    monkeypatch.setattr(callbacks, "_lease", threading.Lock())
    monkeypatch.setattr(callbacks, "CALLBACK_WORKING_ROOT", tmp_path / "c2-work")
    monkeypatch.setattr(callbacks, "_open_transfer_volume", open_vol)
    monkeypatch.setattr(callbacks, "verify_worker_activation", lambda: None)
    monkeypatch.setattr(callbacks, "verify_modal_runtime", lambda _r: None)
    monkeypatch.setattr(callbacks, "verify_modal_function", lambda _f: None)
    monkeypatch.setattr(callbacks, "try_capture_modal_task_id", lambda _r: "ta-callee2")

    remote_callee = _make_remote_callee(
        image, CalledOperation(ZeroBlobCallee), key="zero"
    )

    class _FakeFn:
        def spawn(self, payload: bytes) -> object:
            return type(
                "_Call",
                (),
                {
                    "get": lambda self: invoke_callback(payload),
                    "cancel": lambda self, **kw: None,
                },
            )()

    monkeypatch.setattr(callbacks, "_lookup_modal_cls", lambda _callee: _FakeFn())

    dispatcher = RemoteModalCallbackDispatcher((remote_callee,))
    call_dir = tmp_path / "c1-zero"
    call_dir.mkdir()
    req = CalleeInvocationRequest(call_id="call-zero", selection_key="zero")
    with modal_callback_transfer_scope(
        volume_id="vo-unused", prefix="/callbacks/unit-0"
    ):
        response = dispatcher.invoke(
            "zero", req, call_dir=call_dir, cancel_callback=lambda _h: None
        )
    assert response.status == "ok"
    open_vol.assert_not_called()


def test_cancel_hook_and_unknown_ownership_poison_lease(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    image, _, _ = prepared
    lease = threading.Lock()
    monkeypatch.setattr(callbacks, "_lease", lease)
    monkeypatch.setattr(callbacks, "CALLBACK_WORKING_ROOT", tmp_path / "c2-work")
    monkeypatch.setattr(callbacks, "verify_worker_activation", lambda: None)
    monkeypatch.setattr(callbacks, "verify_modal_runtime", lambda _r: None)
    monkeypatch.setattr(callbacks, "verify_modal_function", lambda _f: None)
    monkeypatch.setattr(callbacks, "try_capture_modal_task_id", lambda _r: "ta-callee3")
    monkeypatch.setattr(
        callbacks,
        "execute_local_call",
        Mock(side_effect=CommandOwnershipError("simulated unresolved cleanup")),
    )

    remote_callee = _make_remote_callee(
        image, CalledOperation(ZeroBlobCallee), key="poison"
    )

    cancelled: list[bool] = []
    registered_hooks: list[object] = []

    class _FakeCall:
        def __init__(self, payload: bytes) -> None:
            self._payload = payload

        def get(self) -> bytes:
            return invoke_callback(self._payload)

        def cancel(self, *, terminate_containers: bool = False) -> None:
            cancelled.append(terminate_containers)

    class _FakeFn:
        def spawn(self, payload: bytes) -> _FakeCall:
            return _FakeCall(payload)

    monkeypatch.setattr(callbacks, "_lookup_modal_cls", lambda _callee: _FakeFn())

    def _capture_hook(hook: object) -> None:
        if hook is not None:
            registered_hooks.append(hook)

    dispatcher = RemoteModalCallbackDispatcher((remote_callee,))
    call_dir = tmp_path / "c1-poison"
    call_dir.mkdir()
    req = CalleeInvocationRequest(call_id="call-poison", selection_key="poison")
    with (
        modal_callback_transfer_scope(
            volume_id="vo-unused", prefix="/callbacks/unit-0"
        ),
        pytest.raises(CommandOwnershipError),
    ):
        dispatcher.invoke(
            "poison", req, call_dir=call_dir, cancel_callback=_capture_hook
        )

    # Cancel hook invokes call.cancel(terminate_containers=False).
    assert len(registered_hooks) == 1
    registered_hooks[0]()  # type: ignore[operator]
    assert cancelled == [False]

    # Container 2 lease stays permanently locked after OwnershipState.UNKNOWN!
    assert lease.locked()


def test_remote_callback_dispatcher_retries_transient_poll_error_without_respawning(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import grpclib.exceptions
    import modal.exception

    image, _, _ = prepared
    monkeypatch.setattr(callbacks, "_lease", threading.Lock())
    monkeypatch.setattr(callbacks, "CALLBACK_WORKING_ROOT", tmp_path / "c2-retry")
    monkeypatch.setattr(callbacks, "verify_worker_activation", lambda: None)
    monkeypatch.setattr(callbacks, "verify_modal_runtime", lambda _r: None)
    monkeypatch.setattr(callbacks, "verify_modal_function", lambda _f: None)
    monkeypatch.setattr(callbacks, "try_capture_modal_task_id", lambda _r: "ta-retry1")
    monkeypatch.setattr(callbacks, "_POLL_RETRY_BUDGET_SECONDS", 5.0)
    monkeypatch.setattr(callbacks, "_POLL_INITIAL_BACKOFF_SECONDS", 0.005)
    monkeypatch.setattr(callbacks, "_POLL_MAX_BACKOFF_SECONDS", 0.01)

    remote_callee = _make_remote_callee(
        image, CalledOperation(ZeroBlobCallee), key="zero"
    )
    spawn_count = 0
    get_count = 0

    class _RetryingCall:
        def __init__(self, payload: bytes) -> None:
            self._payload = payload

        def get(self) -> bytes:
            nonlocal get_count
            get_count += 1
            if get_count == 1:
                msg = "transient drop"
                raise modal.exception.ConnectionError(msg)
            if get_count == 2:
                msg = "stream reset"
                raise grpclib.exceptions.StreamTerminatedError(msg)
            return invoke_callback(self._payload)

        def cancel(self, *, terminate_containers: bool = False) -> None:
            del terminate_containers

    class _FakeFn:
        def spawn(self, payload: bytes) -> _RetryingCall:
            nonlocal spawn_count
            spawn_count += 1
            return _RetryingCall(payload)

    monkeypatch.setattr(callbacks, "_lookup_modal_cls", lambda _callee: _FakeFn())

    dispatcher = RemoteModalCallbackDispatcher((remote_callee,))
    call_dir = tmp_path / "c1-retry"
    call_dir.mkdir()
    req = CalleeInvocationRequest(call_id="call-retry", selection_key="zero")
    with modal_callback_transfer_scope(
        volume_id="vo-unused", prefix="/callbacks/unit-0"
    ):
        response = dispatcher.invoke(
            "zero", req, call_dir=call_dir, cancel_callback=lambda _h: None
        )
    assert response.status == "ok"
    assert spawn_count == 1
    assert get_count == 3


@pytest.mark.parametrize(
    "stage", ["pre_gate", "download_blobs", "execute", "upload_blobs"]
)
def test_invoke_callback_input_cancellation_releases_lease_on_closed_and_allows_reuse(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    stage: str,
) -> None:
    from uuid import uuid4

    from modal.exception import InputCancellation

    from artisan.modal.callbacks import ModalCallbackCall, ModalCallbackResult

    image, _, _ = prepared
    lease = threading.Lock()
    volume = InMemoryVolume("vo-cb-cancel")
    monkeypatch.setattr(callbacks, "_lease", lease)
    monkeypatch.setattr(callbacks, "CALLBACK_WORKING_ROOT", tmp_path / "c2-cancel")
    monkeypatch.setattr(callbacks, "_open_transfer_volume", lambda _vid: volume)
    monkeypatch.setattr(callbacks, "verify_worker_activation", lambda: None)
    monkeypatch.setattr(callbacks, "verify_modal_runtime", lambda _r: None)
    monkeypatch.setattr(callbacks, "verify_modal_function", lambda _f: None)
    monkeypatch.setattr(
        callbacks, "try_capture_modal_task_id", lambda _r: "ta-cbcancel1"
    )

    remote_callee = _make_remote_callee(
        image, CalledOperation(MetricEchoCallee), key="echo"
    )
    call_dir = tmp_path / "c1-cancel"
    call_dir.mkdir()
    src = MetricArtifact.draft({"v": 7}, "in_m").finalize()
    wire_in, wire_assocs, wire_refs = serialize_inputs_to_wire(
        {"item": [src]}, call_dir=call_dir
    )
    transfer_prefix = "/callbacks/unit-0/call-cancel"
    callbacks._upload_blobs(
        volume,
        transfer_prefix,
        callbacks.collect_blob_paths(wire_in, wire_assocs, wire_refs),
        call_dir,
        required_prefix="in",
    )
    req = CalleeInvocationRequest(
        call_id="call-cancel",
        selection_key="echo",
        inputs=wire_in,
        associations=wire_assocs,
        config_references=wire_refs,
        step_number=1,
    )
    cancel_nonce = uuid4()
    modal_call = ModalCallbackCall(
        nonce=cancel_nonce,
        call_id=req.call_id,
        transfer_volume_id=volume.object_id,
        transfer_prefix=transfer_prefix,
        function=remote_callee.function,
        runtime=remote_callee.runtime,
        callee_payload=remote_callee.callee_payload,
        request=req,
    )

    real_reject = callbacks.reject_nested_native_scope
    real_download = callbacks._download_blobs
    real_execute = callbacks.execute_local_call
    real_upload = callbacks._upload_blobs
    should_cancel = True

    if stage == "pre_gate":

        def cancel_pre_gate() -> None:
            if should_cancel:
                raise InputCancellation()
            real_reject()

        monkeypatch.setattr(callbacks, "reject_nested_native_scope", cancel_pre_gate)
    elif stage == "download_blobs":

        def cancel_download(*args: object, **kwargs: object) -> None:
            if should_cancel:
                raise InputCancellation()
            real_download(*args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(callbacks, "_download_blobs", cancel_download)
    elif stage == "execute":

        def cancel_execute(*args: object, **kwargs: object) -> object:
            if should_cancel:
                raise InputCancellation()
            return real_execute(*args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(callbacks, "execute_local_call", cancel_execute)
    else:

        def cancel_upload(*args: object, **kwargs: object) -> None:
            if should_cancel:
                raise InputCancellation()
            real_upload(*args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(callbacks, "_upload_blobs", cancel_upload)

    with pytest.raises(InputCancellation):
        invoke_callback(modal_call.model_dump_json().encode())

    assert not (tmp_path / "c2-cancel" / f"call-{cancel_nonce}").exists()
    assert not lease.locked()

    # Subsequent healthy callback on the same warm container succeeds cleanly.
    should_cancel = False
    healthy_call = modal_call.model_copy(update={"nonce": uuid4()})
    raw = invoke_callback(healthy_call.model_dump_json().encode())
    result = ModalCallbackResult.model_validate_json(raw)
    assert result.ownership.value == "closed"
    assert result.response is not None
    assert not lease.locked()


@pytest.mark.parametrize("kind", ["unknown_gate_input_cancel", "keyboard_interrupt"])
def test_invoke_callback_unknown_input_cancel_and_keyboard_interrupt_poison_lease(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    kind: str,
) -> None:
    from uuid import uuid4

    from modal.exception import InputCancellation

    from artisan.modal.callbacks import ModalCallbackCall

    image, _, _ = prepared
    lease = threading.Lock()
    retained: list[object] = []
    monkeypatch.setattr(callbacks, "_lease", lease)
    monkeypatch.setattr(callbacks, "_retained_gates", retained)
    monkeypatch.setattr(callbacks, "CALLBACK_WORKING_ROOT", tmp_path / "c2-poison")
    monkeypatch.setattr(callbacks, "verify_worker_activation", lambda: None)
    monkeypatch.setattr(callbacks, "verify_modal_runtime", lambda _r: None)
    monkeypatch.setattr(callbacks, "verify_modal_function", lambda _f: None)
    monkeypatch.setattr(
        callbacks, "try_capture_modal_task_id", lambda _r: "ta-cbpoison1"
    )

    finish_calls: list[bool] = []
    if kind == "unknown_gate_input_cancel":
        monkeypatch.setattr(
            callbacks,
            "execute_local_call",
            Mock(side_effect=InputCancellation()),
        )
        monkeypatch.setattr(
            callbacks,
            "_finish_gate",
            lambda _gate, *, failed: finish_calls.append(failed) or False,
        )
        expected_exc: type[BaseException] = InputCancellation
    else:
        monkeypatch.setattr(
            callbacks,
            "execute_local_call",
            Mock(side_effect=KeyboardInterrupt("preempted")),
        )
        monkeypatch.setattr(
            callbacks,
            "_finish_gate",
            lambda _gate, *, failed: finish_calls.append(failed) or True,
        )
        expected_exc = KeyboardInterrupt

    remote_callee = _make_remote_callee(
        image, CalledOperation(ZeroBlobCallee), key="zero"
    )
    nonce = uuid4()
    modal_call = ModalCallbackCall(
        nonce=nonce,
        call_id="call-poison2",
        transfer_volume_id="vo-unused",
        transfer_prefix="/callbacks/unit-0/call-poison2",
        function=remote_callee.function,
        runtime=remote_callee.runtime,
        callee_payload=remote_callee.callee_payload,
        request=CalleeInvocationRequest(call_id="call-poison2", selection_key="zero"),
    )

    with pytest.raises(expected_exc):
        invoke_callback(modal_call.model_dump_json().encode())

    assert finish_calls == [True]
    assert (tmp_path / "c2-poison" / f"call-{nonce}").exists()
    assert lease.locked()
    assert len(retained) == (1 if kind == "unknown_gate_input_cancel" else 0)


def test_callback_preemption_retry_after_output_upload_uses_fresh_attempt_prefix(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from artisan.modal.callbacks import ModalCallbackResult

    image, _, _ = prepared
    volume = InMemoryVolume("vo-preempt-retry")
    monkeypatch.setattr(callbacks, "_lease", threading.Lock())
    monkeypatch.setattr(callbacks, "CALLBACK_WORKING_ROOT", tmp_path / "c2-preempt")
    monkeypatch.setattr(callbacks, "_open_transfer_volume", lambda _vid: volume)
    monkeypatch.setattr(callbacks, "verify_worker_activation", lambda: None)
    monkeypatch.setattr(callbacks, "verify_modal_runtime", lambda _r: None)
    monkeypatch.setattr(callbacks, "verify_modal_function", lambda _f: None)
    monkeypatch.setattr(
        callbacks, "try_capture_modal_task_id", lambda _r: "ta-preempt1"
    )

    remote_callee = _make_remote_callee(
        image, CalledOperation(MetricEchoCallee), key="echo"
    )
    attempt_ids: list[object] = []

    class _PreemptedRetryCall:
        def __init__(self, payload: bytes) -> None:
            self._payload = payload

        def get(self) -> bytes:
            # First attempt uploads output blobs to transfer volume, then is
            # discarded as if preempted before returning to the caller.
            first_raw = invoke_callback(self._payload)
            first_result = ModalCallbackResult.model_validate_json(first_raw)
            assert first_result.output_attempt_id is not None
            attempt_ids.append(first_result.output_attempt_id)
            assert any(
                f"/out-{first_result.output_attempt_id}/" in path
                for path in volume.files
            )
            # Server retries the identical payload on a fresh container without
            # hitting FileExistsError under batch_upload(force=False).
            second_raw = invoke_callback(self._payload)
            second_result = ModalCallbackResult.model_validate_json(second_raw)
            assert second_result.output_attempt_id is not None
            attempt_ids.append(second_result.output_attempt_id)
            return second_raw

        def cancel(self, *, terminate_containers: bool = False) -> None:
            del terminate_containers

    class _FakeFn:
        def spawn(self, payload: bytes) -> _PreemptedRetryCall:
            return _PreemptedRetryCall(payload)

    monkeypatch.setattr(callbacks, "_lookup_modal_cls", lambda _callee: _FakeFn())

    dispatcher = RemoteModalCallbackDispatcher((remote_callee,))
    call_dir = tmp_path / "c1-preempt"
    call_dir.mkdir()
    src = MetricArtifact.draft({"v": 11}, "in_m").finalize()
    wire_in, wire_assocs, wire_refs = serialize_inputs_to_wire(
        {"item": [src]}, call_dir=call_dir
    )
    req = CalleeInvocationRequest(
        call_id="call-preempt",
        selection_key="echo",
        inputs=wire_in,
        associations=wire_assocs,
        config_references=wire_refs,
        step_number=2,
    )
    with modal_callback_transfer_scope(
        volume_id="vo-preempt-retry", prefix="/callbacks/unit-0"
    ):
        response = dispatcher.invoke(
            "echo", req, call_dir=call_dir, cancel_callback=lambda _h: None
        )

    assert len(attempt_ids) == 2
    assert attempt_ids[0] != attempt_ids[1]
    result = hydrate_response_to_result(response, call_dir=call_dir)
    out_metric = result.artifacts["out"][0]
    assert isinstance(out_metric, MetricArtifact)
    assert out_metric.values == {"doubled": 22}
    # Both attempt prefixes under transfer_prefix were cleaned up.
    assert volume.files == {}


def test_callback_result_rejects_invalid_or_missing_output_attempt_id(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from uuid import uuid4

    from pydantic import ValidationError

    from artisan.modal.callbacks import ModalCallbackCall, ModalCallbackResult
    from artisan.orchestration.runner_api import OwnershipState
    from artisan.schemas.execution.callback_wire import CallbackError

    # Non-UUID output_attempt_id values cannot redirect downloads outside transfer_prefix.
    with pytest.raises(ValidationError):
        ModalCallbackResult.model_validate(
            {
                "nonce": str(uuid4()),
                "call_id": "call-bad",
                "ownership": "closed",
                "response": {"call_id": "call-bad", "status": "ok"},
                "output_attempt_id": "../escape",
            }
        )

    # Error/unknown results cannot carry an output_attempt_id.
    with pytest.raises(ValidationError, match="output_attempt_id"):
        ModalCallbackResult(
            nonce=uuid4(),
            call_id="call-err",
            ownership=OwnershipState.CLOSED,
            error=CallbackError(
                call_id="call-err", error_type="ValueError", message="boom"
            ),
            output_attempt_id=uuid4(),
        )

    # Missing output_attempt_id when output blobs exist fails fast on caller side.
    image, _, _ = prepared
    volume = InMemoryVolume("vo-missing-attempt")
    monkeypatch.setattr(callbacks, "_lease", threading.Lock())
    monkeypatch.setattr(callbacks, "CALLBACK_WORKING_ROOT", tmp_path / "c2-missing")
    monkeypatch.setattr(callbacks, "_open_transfer_volume", lambda _vid: volume)
    monkeypatch.setattr(callbacks, "verify_worker_activation", lambda: None)
    monkeypatch.setattr(callbacks, "verify_modal_runtime", lambda _r: None)
    monkeypatch.setattr(callbacks, "verify_modal_function", lambda _f: None)
    monkeypatch.setattr(callbacks, "try_capture_modal_task_id", lambda _r: None)

    remote_callee = _make_remote_callee(
        image, CalledOperation(MetricEchoCallee), key="echo"
    )

    class _StrippedAttemptCall:
        def __init__(self, payload: bytes) -> None:
            self._payload = payload

        def get(self) -> bytes:
            raw = invoke_callback(self._payload)
            parsed = ModalCallbackResult.model_validate_json(raw)
            stripped = parsed.model_copy(update={"output_attempt_id": None})
            return stripped.model_dump_json().encode()

        def cancel(self, *, terminate_containers: bool = False) -> None:
            del terminate_containers

    class _FakeFn:
        def spawn(self, payload: bytes) -> _StrippedAttemptCall:
            ModalCallbackCall.model_validate_json(payload)
            return _StrippedAttemptCall(payload)

    monkeypatch.setattr(callbacks, "_lookup_modal_cls", lambda _callee: _FakeFn())
    dispatcher = RemoteModalCallbackDispatcher((remote_callee,))
    call_dir = tmp_path / "c1-missing"
    call_dir.mkdir()
    src = MetricArtifact.draft({"v": 3}, "in_m").finalize()
    wire_in, wire_assocs, wire_refs = serialize_inputs_to_wire(
        {"item": [src]}, call_dir=call_dir
    )
    req = CalleeInvocationRequest(
        call_id="call-missing-attempt",
        selection_key="echo",
        inputs=wire_in,
        associations=wire_assocs,
        config_references=wire_refs,
    )
    with (
        modal_callback_transfer_scope(
            volume_id="vo-missing-attempt", prefix="/callbacks/unit-0"
        ),
        pytest.raises(ValueError, match="output_attempt_id"),
    ):
        dispatcher.invoke(
            "echo", req, call_dir=call_dir, cancel_callback=lambda _h: None
        )


@pytest.mark.parametrize(
    ("exc_factory", "cancel_raises"),
    [
        (lambda: KeyboardInterrupt("parent preempted"), False),
        (lambda: KeyboardInterrupt("parent preempted"), True),
        (lambda: RuntimeError("poll aborted"), False),
    ],
    ids=["keyboard_interrupt", "keyboard_interrupt_cancel_fails", "runtime_error"],
)
def test_remote_callback_dispatcher_cancels_spawned_call_on_base_exception(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    exc_factory: object,
    cancel_raises: bool,
) -> None:
    image, _, _ = prepared
    remote_callee = _make_remote_callee(
        image, CalledOperation(ZeroBlobCallee), key="zero"
    )
    cancelled: list[bool] = []
    expected_exc = exc_factory()  # type: ignore[operator]

    class _FailingCall:
        def get(self) -> bytes:
            raise expected_exc

        def cancel(self, *, terminate_containers: bool = False) -> None:
            cancelled.append(terminate_containers)
            if cancel_raises:
                msg = "cancel transport error"
                raise OSError(msg)

    class _FakeFn:
        def spawn(self, payload: bytes) -> _FailingCall:
            del payload
            return _FailingCall()

    monkeypatch.setattr(callbacks, "_lookup_modal_cls", lambda _callee: _FakeFn())
    dispatcher = RemoteModalCallbackDispatcher((remote_callee,))
    call_dir = tmp_path / "c1-cancel-exc"
    call_dir.mkdir()
    req = CalleeInvocationRequest(call_id="call-cancel-exc", selection_key="zero")
    with (
        modal_callback_transfer_scope(
            volume_id="vo-unused", prefix="/callbacks/unit-0"
        ),
        pytest.raises(type(expected_exc)),
    ):
        dispatcher.invoke(
            "zero", req, call_dir=call_dir, cancel_callback=lambda _h: None
        )
    assert cancelled == [False]


def test_callback_error_keeps_public_variables_readable(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from uuid import uuid4

    from artisan.modal.callbacks import ModalCallbackCall, ModalCallbackResult

    def fail() -> None:
        raise ValueError(MESSAGE)

    monkeypatch.setattr(callbacks, "_lease", threading.Lock())
    monkeypatch.setattr(callbacks, "CALLBACK_WORKING_ROOT", tmp_path / "callbacks")
    monkeypatch.setattr(callbacks, "verify_worker_activation", fail)
    monkeypatch.setattr(callbacks, "try_capture_modal_task_id", lambda _r: "ta-public1")
    callee = _make_remote_callee(
        prepared[0], CalledOperation(ZeroBlobCallee), key="zero"
    )
    call = ModalCallbackCall(
        nonce=uuid4(),
        call_id="call-public",
        transfer_volume_id="vo-unused",
        transfer_prefix="/callbacks/unit-0/call-public",
        function=callee.function,
        runtime=callee.runtime,
        callee_payload=callee.callee_payload,
        request=CalleeInvocationRequest(
            call_id="call-public",
            selection_key="zero",
            runtime_env=RUNTIME_ENV,
            public_runtime_env=PUBLIC_RUNTIME_ENV,
        ),
    )
    raw = invoke_callback(call.model_dump_json().encode())
    error = ModalCallbackResult.model_validate_json(raw).error
    assert error is not None
    assert error.message == REDACTED_MESSAGE
    assert "xyz" not in raw.decode()


@pytest.mark.parametrize("failure_kind", ["input_cancellation", "ordinary_exception"])
def test_invoke_callback_respects_uncertain_invocation_even_when_gate_closes(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    failure_kind: str,
) -> None:
    from uuid import uuid4

    from modal.exception import InputCancellation

    from artisan.modal.callbacks import ModalCallbackCall, ModalCallbackResult
    from artisan.orchestration.runner_api import OwnershipState

    image, _, _ = prepared
    lease = threading.Lock()
    retained: list[object] = []
    monkeypatch.setattr(callbacks, "_lease", lease)
    monkeypatch.setattr(callbacks, "_retained_gates", retained)
    monkeypatch.setattr(callbacks, "CALLBACK_WORKING_ROOT", tmp_path / "c2-uncertain")
    monkeypatch.setattr(callbacks, "verify_worker_activation", lambda: None)
    monkeypatch.setattr(callbacks, "verify_modal_runtime", lambda _r: None)
    monkeypatch.setattr(callbacks, "verify_modal_function", lambda _f: None)
    monkeypatch.setattr(
        callbacks, "try_capture_modal_task_id", lambda _r: "ta-cbuncert1"
    )

    def uncertain_execute(*_args: object, **_kwargs: object) -> object:
        callbacks.mark_active_invocation_uncertain()
        if failure_kind == "input_cancellation":
            raise InputCancellation()
        msg = "callback logic failed after uncertain child"
        raise ValueError(msg)

    monkeypatch.setattr(callbacks, "execute_local_call", uncertain_execute)

    remote_callee = _make_remote_callee(
        image, CalledOperation(ZeroBlobCallee), key="zero"
    )
    nonce = uuid4()
    modal_call = ModalCallbackCall(
        nonce=nonce,
        call_id="call-uncertain",
        transfer_volume_id="vo-unused",
        transfer_prefix="/callbacks/unit-0/call-uncertain",
        function=remote_callee.function,
        runtime=remote_callee.runtime,
        callee_payload=remote_callee.callee_payload,
        request=CalleeInvocationRequest(call_id="call-uncertain", selection_key="zero"),
    )

    if failure_kind == "input_cancellation":
        with pytest.raises(InputCancellation):
            invoke_callback(modal_call.model_dump_json().encode())
    else:
        raw = invoke_callback(modal_call.model_dump_json().encode())
        result = ModalCallbackResult.model_validate_json(raw)
        assert result.ownership == OwnershipState.UNKNOWN
        assert result.response is None

    assert (tmp_path / "c2-uncertain" / f"call-{nonce}").exists()
    assert lease.locked()
    assert len(retained) == 1


def test_remote_callback_dispatcher_cancel_hook_wakes_poll_backoff_and_deduplicates_cancel(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import time

    import modal.exception

    image, _, _ = prepared
    monkeypatch.setattr(callbacks, "_POLL_RETRY_BUDGET_SECONDS", 30.0)
    monkeypatch.setattr(callbacks, "_POLL_INITIAL_BACKOFF_SECONDS", 10.0)
    monkeypatch.setattr(callbacks, "_POLL_MAX_BACKOFF_SECONDS", 15.0)

    remote_callee = _make_remote_callee(
        image, CalledOperation(ZeroBlobCallee), key="zero"
    )
    first_error = threading.Event()
    hook_registered = threading.Event()
    captured_hook: list[object] = []
    cancelled: list[bool] = []
    get_count = 0

    class _TransientCall:
        def get(self) -> bytes:
            nonlocal get_count
            get_count += 1
            first_error.set()
            msg = "transient disconnect"
            raise modal.exception.ConnectionError(msg)

        def cancel(self, *, terminate_containers: bool = False) -> None:
            cancelled.append(terminate_containers)

    class _FakeFn:
        def spawn(self, payload: bytes) -> _TransientCall:
            del payload
            return _TransientCall()

    monkeypatch.setattr(callbacks, "_lookup_modal_cls", lambda _callee: _FakeFn())
    dispatcher = RemoteModalCallbackDispatcher((remote_callee,))
    call_dir = tmp_path / "c1-hook-backoff"
    call_dir.mkdir()
    req = CalleeInvocationRequest(call_id="call-hook-backoff", selection_key="zero")

    def _register(hook: object) -> None:
        if hook is not None:
            captured_hook.append(hook)
            hook_registered.set()

    def _trigger_cancel() -> None:
        assert hook_registered.wait(5)
        assert first_error.wait(5)
        time.sleep(0.05)
        captured_hook[0]()  # type: ignore[operator]

    canceller = threading.Thread(target=_trigger_cancel, daemon=True)
    canceller.start()
    started = time.monotonic()
    with (
        modal_callback_transfer_scope(
            volume_id="vo-unused", prefix="/callbacks/unit-0"
        ),
        pytest.raises(modal.exception.ConnectionError),
    ):
        dispatcher.invoke("zero", req, call_dir=call_dir, cancel_callback=_register)
    elapsed = time.monotonic() - started
    canceller.join(timeout=5)

    assert elapsed < 1.0
    assert get_count == 1
    assert cancelled == [False]


@pytest.mark.parametrize("max_containers", [None, 6])
def test_lookup_modal_cls_forwards_callee_max_containers(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    max_containers: int | None,
) -> None:
    import artisan.modal._cls_workers as cls_workers

    image, _, _ = prepared
    callee = _make_remote_callee(
        image, CalledOperation(ZeroBlobCallee), key="zero"
    ).model_copy(update={"max_containers": max_containers})
    captured: dict[str, object] = {}

    def _fake_bind(*args: object, **kwargs: object) -> object:
        captured["args"] = args
        captured["kwargs"] = kwargs
        return "bound-fn"

    monkeypatch.setattr(cls_workers, "bind_worker_cls", _fake_bind)
    assert callbacks._lookup_modal_cls(callee) == "bound-fn"
    assert captured["args"] == (
        callee.app_name,
        callee.cls_name,
        callee.method_name,
        callee.function,
    )
    assert captured["kwargs"] == {
        "environment_name": callee.environment_name,
        "max_containers": max_containers,
    }


@pytest.mark.parametrize("bad_max", [0, -2, True, False, "4"])
def test_remote_modal_called_operation_rejects_invalid_max_containers(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    bad_max: object,
) -> None:
    image, _, _ = prepared
    callee = _make_remote_callee(image, CalledOperation(ZeroBlobCallee), key="zero")
    with pytest.raises(ValueError):
        RemoteModalCalledOperation.model_validate(
            {**callee.model_dump(), "max_containers": bad_max}
        )
