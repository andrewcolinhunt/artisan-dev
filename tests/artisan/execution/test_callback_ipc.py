"""Tests for Parent-Worker AF_UNIX callback IPC, stdlib client, and child supervision."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar

import pytest
from fixtures.public_environment import (
    MESSAGE,
    PUBLIC_RUNTIME_ENV,
    REDACTED_MESSAGE,
    RUNTIME_ENV,
)

from artisan.composites.base.compiler import compile_definition
from artisan.execution import (
    CalledOperation,
    _isolated_callback_worker,
    run_operation,
)
from artisan.execution.callback_client import (
    CallbackClient,
    CallbackExecutionError,
)
from artisan.execution.callback_router import CallbackRouter, CallbackServer
from artisan.execution.environments.observed_worker import observe_current_worker
from artisan.execution.worker_bootstrap import serialize_worker_call
from artisan.operations.base import OperationDefinition
from artisan.operations.examples import DataGenerator, DataTransformer
from artisan.schemas import (
    ArtifactResult,
    ExecutionConfigArtifact,
    FileRefArtifact,
    InputSpec,
    MetricArtifact,
    OutputSpec,
)
from artisan.schemas.execution.callback_wire import (
    CallbackError,
    CalleeInvocationRequest,
)
from artisan.schemas.execution.called_operations import InProcessCalledOperation
from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)
from artisan.utils import command_supervisor
from artisan.utils.command_supervisor import (
    CommandOwnershipError,
    managed_invocation,
    scoped_child_invocation,
)


class EchoFileAndParentRef(OperationDefinition):
    """Test operation accepting FileRef, parent_ref Metric, and returning FileRef + Metric."""

    name = "echo_file_and_parent_ref"

    class InputRole(StrEnum):
        blob = "blob"
        weight = "weight"

    class OutputRole(StrEnum):
        result = "result"
        summary = "summary"

    inputs: ClassVar = {
        "blob": InputSpec(artifact_type="file_ref", required=True),
        "weight": InputSpec(artifact_type="metric", required=False),
    }
    outputs: ClassVar = {
        "result": OutputSpec(
            artifact_type="file_ref", derives_from={"inputs": ["blob"]}
        ),
        "summary": OutputSpec(
            artifact_type="metric", derives_from={"inputs": ["blob"]}
        ),
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, object]:
        blob = inputs.input_artifacts["blob"][0]
        weights = inputs.input_artifacts.get("weight", [])
        return {
            "content": blob.read_content().decode("utf-8"),
            "weight_val": weights[0].values.get("w") if weights else None,
        }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, object]:
        return dict(inputs.inputs)

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        assert inputs.files_dir is not None
        out_file = Path(inputs.files_dir) / "echoed.txt"
        content_val = inputs.memory_outputs["content"][0]
        weight_val = inputs.memory_outputs["weight_val"][0]
        text = f"ECHO:{content_val}:W={weight_val}"
        out_file.write_text(text)
        import xxhash

        digest = xxhash.xxh3_128(text.encode()).hexdigest()
        file_art = FileRefArtifact.draft(
            path=str(out_file),
            content_hash=digest,
            size_bytes=len(text.encode()),
            original_name="echoed",
            extension=".txt",
        )
        metric_art = MetricArtifact.draft(
            {"text": text, "weight": inputs.memory_outputs["weight_val"]},
            "summary",
        )
        blob_id = inputs.input_artifacts["blob"][0].artifact_id
        assert blob_id is not None
        result = ArtifactResult()
        result.add_artifact("result", file_art, sources={"blob": [blob_id]})
        result.add_artifact("summary", metric_art, sources={"blob": [blob_id]})
        return result


class ConfigRefProducer(OperationDefinition):
    """Emit an ExecutionConfigArtifact referencing an input MetricArtifact."""

    name = "config_ref_producer_ipc"

    class InputRole(StrEnum):
        item = "item"

    class OutputRole(StrEnum):
        config = "config"

    inputs: ClassVar = {"item": InputSpec(artifact_type="metric", required=True)}
    outputs: ClassVar = {
        "config": OutputSpec(artifact_type="config", derives_from={"inputs": ["item"]}),
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, object]:
        return {}

    def execute_function(self, inputs: ExecuteInput) -> dict[str, object]:
        return {}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        src = inputs.input_artifacts["item"][0]
        assert src.artifact_id is not None
        cfg = ExecutionConfigArtifact.draft(
            content={"target": {"$artifact": src.artifact_id}},
            original_name="cfg",
        )
        result = ArtifactResult()
        result.add_artifact("config", cfg, sources={"item": [src.artifact_id]})
        return result


class FailingCallbackOp(OperationDefinition):
    name = "failing_callback_ipc_op"
    inputs: ClassVar = {}
    outputs: ClassVar = {}

    def execute_function(self, inputs: ExecuteInput) -> None:
        msg = "boom with secret=TOP_SECRET_VALUE_999"
        raise RuntimeError(msg)


def _build_server_router(
    tmp_path: Path,
    called_operations: dict[str, CalledOperation],
    *,
    parent_artifacts: dict[str, object] | None = None,
    sensitive_values: tuple[str, ...] = (),
) -> CallbackRouter:
    plan = compile_definition(DataGenerator, called_operations=called_operations)
    worker = observe_current_worker(TRANSPORT_PACKAGES)
    return CallbackRouter(
        prepared={
            item.contract.key: InProcessCalledOperation(contract=item.contract)
            for item in plan.called_operations
        },
        in_process_targets={item.contract.key: item for item in plan.called_operations},
        worker_target=worker,
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        runtime_env={},
        working_root=tmp_path,
        step_number=3,
        parent_artifacts=parent_artifacts or {},  # type: ignore[arg-type]
        sensitive_values=sensitive_values,
    )


def test_pure_stdlib_callback_client_in_clean_subprocess(tmp_path: Path) -> None:
    """Verify callback_client.py imports zero non-stdlib modules and round-trips files & parent_refs."""
    parent_metric = MetricArtifact.draft({"w": 42}, "weights").finalize()
    assert parent_metric.artifact_id is not None
    # Use a >120 char sandbox directory to prove AF_UNIX binds under short /tmp path.
    long_sandbox = tmp_path / ("a" * 60) / ("b" * 70) / "callbacks"
    assert len(str(long_sandbox)) > 120

    router = _build_server_router(
        tmp_path,
        {"echo": CalledOperation(EchoFileAndParentRef)},
        parent_artifacts={parent_metric.artifact_id: parent_metric},
    )
    client_file = (
        Path(__file__).resolve().parents[3] / "src/artisan/execution/callback_client.py"
    )
    script = f"""
import importlib.abc
import importlib.util
import json
import os
import sys
from pathlib import Path

ALLOWED_TOP = set(sys.stdlib_module_names) | {{"builtins", "_frozen_importlib", "_frozen_importlib_external", "callback_client_isolated"}}

class BlockNonStdlib(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        top = fullname.partition(".")[0]
        if top not in ALLOWED_TOP:
            raise ImportError(f"Blocked non-stdlib import: {{fullname}}")
        return None

sys.meta_path.insert(0, BlockNonStdlib())
spec = importlib.util.spec_from_file_location("callback_client_isolated", {str(client_file)!r})
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

client = mod.CallbackClient.from_env()
call_id, call_dir, in_dir = client.prepare_call_dir()
(in_dir / "payload.txt").write_text("hello-pure-stdlib")
reply = client.call_operation(
    "echo",
    call_id=call_id,
    inputs={{
        "blob": [
            {{
                "kind": "file",
                "artifact_type": "file_ref",
                "path": "in/payload.txt",
                "original_name": "payload",
                "extension": ".txt",
                "metadata": {{}},
            }}
        ],
        "weight": [
            {{"kind": "parent_ref", "artifact_id": {parent_metric.artifact_id!r}}}
        ],
    }},
)
out_rel = reply["artifacts"]["result"][0]["blobs"]["file"]
out_text = (call_dir / out_rel).read_text()
print(json.dumps({{"out_text": out_text, "status": reply["status"]}}))
"""
    with CallbackServer(router, callback_dir=long_sandbox) as server:
        assert server.socket_path is not None
        assert len(str(server.socket_path)) < 100
        sock_dir = server.socket_path.parent
        env = {**os.environ, **server.env_vars()}
        proc = subprocess.run(
            [sys.executable, "-I", "-c", script],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
        parsed = json.loads(proc.stdout)
        assert parsed == {"out_text": "ECHO:hello-pure-stdlib:W=42", "status": "ok"}
    # Socket directory cleaned up after server closes.
    assert not sock_dir.exists()


def test_ipc_security_rejects_bad_token_traversal_and_symlink_escape(
    tmp_path: Path,
) -> None:
    router = _build_server_router(
        tmp_path,
        {"echo": CalledOperation(EchoFileAndParentRef)},
    )
    cb_dir = tmp_path / "callbacks"
    secret_file = tmp_path / "outside.txt"
    secret_file.write_text("do-not-read")

    with CallbackServer(router, callback_dir=cb_dir) as server:
        assert server.socket_path is not None
        bad_client = CallbackClient(server.socket_path, "wrong-token", cb_dir)
        with pytest.raises(CallbackExecutionError) as bad_tok:
            bad_client.call_operation("echo")
        assert bad_tok.value.error_type == "PermissionError"

        good_client = CallbackClient(server.socket_path, server.token, cb_dir)
        # Path traversal attempt via ../
        call_id, _call_dir, _in_dir = good_client.prepare_call_dir()
        with pytest.raises(CallbackExecutionError) as trav:
            good_client.call_operation(
                "echo",
                call_id=call_id,
                inputs={
                    "blob": [
                        {
                            "kind": "file",
                            "artifact_type": "file_ref",
                            "path": "in/../../outside.txt",
                        }
                    ]
                },
            )
        assert "escapes" in trav.value.message

        # Symlink escape inside in/
        call_id2, _call_dir2, in_dir2 = good_client.prepare_call_dir()
        (in_dir2 / "link.txt").symlink_to(secret_file)
        with pytest.raises(CallbackExecutionError) as sym:
            good_client.call_operation(
                "echo",
                call_id=call_id2,
                inputs={
                    "blob": [
                        {
                            "kind": "file",
                            "artifact_type": "file_ref",
                            "path": "in/link.txt",
                        }
                    ]
                },
            )
        assert "symlink" in sym.value.message


def test_ipc_error_redacts_secrets_and_token(tmp_path: Path) -> None:
    router = _build_server_router(
        tmp_path,
        {"fail": CalledOperation(FailingCallbackOp)},
        sensitive_values=("TOP_SECRET_VALUE_999",),
    )
    cb_dir = tmp_path / "callbacks"
    with CallbackServer(router, callback_dir=cb_dir) as server:
        assert server.socket_path is not None
        client = CallbackClient(server.socket_path, server.token, cb_dir)
        with pytest.raises(CallbackExecutionError) as raised:
            client.call_operation("fail")
        assert raised.value.error_type in {"RuntimeError", "ExecuteFailure"}
        assert "TOP_SECRET_VALUE_999" not in raised.value.message
        assert "TOP_SECRET_VALUE_999" not in raised.value.remote_traceback
        assert server.token not in raised.value.message
        assert "<redacted>" in raised.value.message


def test_isolated_callback_error_keeps_public_variables_readable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*_args: object) -> None:
        raise ValueError(MESSAGE)

    monkeypatch.setattr(_isolated_callback_worker, "execute_worker_call", fail)
    compatibility = observe_current_worker(TRANSPORT_PACKAGES).compatibility
    assert compatibility is not None
    prepared = serialize_worker_call(int, compatibility=compatibility)
    isolated = tmp_path / "isolated"
    isolated.mkdir()
    (isolated / "header.json").write_text(prepared.header.model_dump_json())
    (isolated / "payload.bin").write_bytes(prepared.payload)
    request = CalleeInvocationRequest(
        call_id="call",
        selection_key="key",
        runtime_env=RUNTIME_ENV,
        public_runtime_env=PUBLIC_RUNTIME_ENV,
    )
    (isolated / "request.json").write_text(request.model_dump_json())
    _isolated_callback_worker.execute_isolated_directory(isolated)
    reply = CallbackError.model_validate_json((isolated / "response.json").read_bytes())
    assert reply.message == REDACTED_MESSAGE
    assert reply.traceback is not None
    assert reply.traceback.endswith(f"ValueError: {REDACTED_MESSAGE}\n")
    assert f'File "{_isolated_callback_worker.__file__}", line ' in reply.traceback


def test_run_operation_in_process_2_hydrates_config_reference_support(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    router = _build_server_router(
        tmp_path,
        {"cfg": CalledOperation(ConfigRefProducer)},
    )
    cb_dir = tmp_path / "callbacks"
    metric = MetricArtifact.draft({"score": 1.25}, "m").finalize()
    with CallbackServer(router, callback_dir=cb_dir) as server:
        for k, v in server.env_vars().items():
            monkeypatch.setenv(k, v)
        result = run_operation(
            ConfigRefProducer,
            selection_key="cfg",
            inputs={"item": [metric]},
        )
        assert result.support is not None
        refs = result.referenced_artifacts("config", index=0)
        assert metric.artifact_id in refs
        assert refs[metric.artifact_id].values == {"score": 1.25}

        # Verify mismatched definition_identity fails cleanly over IPC.
        with pytest.raises(CallbackExecutionError, match="does not match configured"):
            run_operation(
                DataTransformer,
                selection_key="cfg",
                inputs={"item": [metric]},
            )


def test_scoped_child_invocation_preserves_main_thread_current_and_propagates_uncertainty() -> (
    None
):
    with managed_invocation() as parent_inv:
        assert command_supervisor._current is parent_inv
        seen_in_bg: list[object] = []

        def worker_ok() -> None:
            with scoped_child_invocation() as child_inv:
                # Global _current stays parent_inv!
                assert command_supervisor._current is parent_inv
                assert child_inv is not parent_inv
                seen_in_bg.append(child_inv)

        t = threading.Thread(target=worker_ok)
        t.start()
        t.join(timeout=10)
        assert not t.is_alive()
        assert len(seen_in_bg) == 1
        assert command_supervisor._current is parent_inv
        assert not parent_inv.uncertain

    # Uncertainty in child thread propagates back to parent_inv and blocks parent closure.
    with pytest.raises(CommandOwnershipError), managed_invocation() as parent_uncertain:
        assert command_supervisor._current is parent_uncertain

        def worker_uncertain() -> None:
            try:
                with scoped_child_invocation() as child_inv:
                    assert command_supervisor._current is parent_uncertain
                    child_inv.uncertain = True
            except CommandOwnershipError:
                pass

        t2 = threading.Thread(target=worker_uncertain)
        t2.start()
        t2.join(timeout=10)
        assert not t2.is_alive()
        assert command_supervisor._current is parent_uncertain
        assert parent_uncertain.uncertain


def test_callback_server_thread_inherits_parent_contextvars_and_modal_transfer_scope(
    tmp_path: Path,
) -> None:
    """CallbackServer copies the starting thread's ContextVars (e.g. Modal transfer scope)."""
    from contextvars import ContextVar

    from artisan.composites.base.called_operations import capture_called_operations
    from artisan.execution.callback_router import CallbackRouter
    from artisan.execution.environments.observed_worker import observe_current_worker
    from artisan.modal.callbacks import _transfer_scope, modal_callback_transfer_scope
    from artisan.schemas.execution.callback_wire import (
        CallbackResponse,
    )
    from artisan.schemas.execution.called_operations import ExternalCalledOperation
    from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES

    custom_var: ContextVar[str | None] = ContextVar("test_cb_custom", default=None)
    observed: dict[str, object] = {}

    class _InspectContextDispatcher:
        def invoke(
            self,
            selection_key: str,
            request: CalleeInvocationRequest,
            *,
            call_dir: Path,
            cancel_callback: Any,
        ) -> CallbackResponse:
            del selection_key, call_dir, cancel_callback
            scope = _transfer_scope.get()
            observed["custom"] = custom_var.get()
            observed["volume_id"] = scope.volume_id if scope is not None else None
            observed["prefix"] = scope.prefix if scope is not None else None
            observed["thread_name"] = threading.current_thread().name
            return CallbackResponse(call_id=request.call_id)

    captured = capture_called_operations(
        {"remote": CalledOperation(EchoFileAndParentRef)}
    )[0]
    entry = ExternalCalledOperation(
        contract=captured.contract,
        callee_software_digest="a" * 64,
    )
    worker = observe_current_worker(TRANSPORT_PACKAGES)
    router = CallbackRouter(
        prepared={"remote": entry},
        in_process_targets={},
        worker_target=worker,
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        runtime_env={},
        working_root=tmp_path / "work",
        isolated_dispatcher=_InspectContextDispatcher(),
    )
    cb_dir = tmp_path / "callbacks"
    token = custom_var.set("inherited-value")
    try:
        with (
            modal_callback_transfer_scope(
                volume_id="vo-123456", prefix="/callbacks/unit-0"
            ),
            CallbackServer(router, callback_dir=cb_dir) as server,
        ):
            assert server.socket_path is not None
            client = CallbackClient(server.socket_path, server.token, cb_dir)
            reply = client.call_operation("remote")
            assert reply["status"] == "ok"
    finally:
        custom_var.reset(token)

    assert observed == {
        "custom": "inherited-value",
        "volume_id": "vo-123456",
        "prefix": "/callbacks/unit-0",
        "thread_name": "artisan-callback-server",
    }
