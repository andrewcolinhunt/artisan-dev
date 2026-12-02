"""Command and function dispatch use the explicit selected adapter."""

from __future__ import annotations

import json
from enum import StrEnum, auto
from pathlib import Path
from typing import Any, ClassVar
from unittest.mock import MagicMock, patch

import pytest
from fixtures.commands import IdentityCommandEnvironment
from pydantic import BaseModel, Field

from artisan.execution.compute.invoke import tool_command_inputs
from artisan.execution.compute.local import LocalExecuteRouter
from artisan.execution.compute.prepared import PreparedExecuteRouter
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.operation_config.tool_spec import ToolSpec
from artisan.schemas.specs.input_models import ExecuteInput
from artisan.schemas.specs.input_spec import InputSpec
from artisan.schemas.specs.output_spec import OutputSpec


def _execute(
    operation: OperationDefinition,
    inputs: ExecuteInput,
    *,
    environment: IdentityCommandEnvironment | None = None,
) -> Any:
    """Use the actual router with a test-only command wrapper, no software claim."""
    router = PreparedExecuteRouter(
        None,
        pixi=Path("unused-test-launcher"),
        system_env=Path("/usr/bin/env"),
        runtime_env={},
        command_environment=lambda _root, _witness: (
            IdentityCommandEnvironment() if environment is None else environment
        ),
    )
    return router.route_execute(operation, [inputs], inputs.execute_dir)[0]


class _EchoTool(OperationDefinition):
    """Command op writing its message to a marker file via bash."""

    class OutputRole(StrEnum):
        result = auto()

    name: ClassVar[str] = "invoke_echo_tool_test"
    description: ClassVar[str] = "Writes a marker file via bash"
    inputs: ClassVar[dict[str, InputSpec]] = {}
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.result: OutputSpec(
            artifact_type=ArtifactTypes.CSV,
            derives_from={"inputs": []},
        ),
    }

    tool: ToolSpec = ToolSpec(executable="bash", interpreter=None)

    class Params(BaseModel):
        message: str = Field(default="hello", description="Message to echo.")

    params: Params = Params()

    def execute_command(self, inputs: dict[str, Any]) -> list[str]:
        return [
            *self.tool.parts(),
            "-c",
            f'echo "{self.params.message}" | tee marker.txt',
        ]


class _FunctionOp(OperationDefinition):
    """Function op returning a value derived from its inputs."""

    class OutputRole(StrEnum):
        result = auto()

    name: ClassVar[str] = "invoke_function_op_test"
    description: ClassVar[str] = "Returns its prepared inputs"
    inputs: ClassVar[dict[str, InputSpec]] = {}
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.result: OutputSpec(
            artifact_type=ArtifactTypes.CSV,
            derives_from={"inputs": []},
        ),
    }

    def execute_function(self, inputs: ExecuteInput) -> Any:
        return {"echo": inputs.inputs}


class _FlagOp(OperationDefinition):
    """run_function_as_command op: Python body shipped via the generated argv."""

    class OutputRole(StrEnum):
        result = auto()

    name: ClassVar[str] = "invoke_flag_op_test"
    description: ClassVar[str] = "Writes nothing; exercises the shim argv"
    run_function_as_command: ClassVar[bool] = True
    inputs: ClassVar[dict[str, InputSpec]] = {}
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.result: OutputSpec(
            artifact_type=ArtifactTypes.CSV,
            derives_from={"inputs": []},
        ),
    }

    def execute_function(self, inputs: ExecuteInput) -> None:
        return None


class TestToolCommandInputs:
    """Single-element-list unwrapping for ``execute_command``."""

    def test_unwraps_single_element_lists(self):
        assert tool_command_inputs({"dataset": ["/a.csv"]}) == {"dataset": "/a.csv"}

    def test_preserves_multi_element_lists(self):
        assert tool_command_inputs({"many": ["/a", "/b"]}) == {"many": ["/a", "/b"]}

    def test_passes_plain_values_through(self):
        assert tool_command_inputs({"plain": "/a"}) == {"plain": "/a"}


class TestInvokeCommandOp:
    """Command form: argv built by the op, performed by the primitive."""

    def test_runs_tool_and_returns_none(self, tmp_path):
        """The tool runs in execute_dir with the unit log captured."""
        op = _EchoTool(params=_EchoTool.Params(message="hi"))
        result = _execute(
            op,
            ExecuteInput(
                execute_dir=str(tmp_path),
                log_path=str(tmp_path / "tool_output.log"),
            ),
        )
        assert result is None
        assert (tmp_path / "marker.txt").read_text().strip() == "hi"
        assert "hi" in (tmp_path / "tool_output.log").read_text()

    def test_execute_command_receives_unwrapped_inputs(self, tmp_path):
        """Per-artifact one-element lists are unwrapped before the slot."""
        seen: list[dict[str, Any]] = []

        class _Spy(_EchoTool):
            def execute_command(self, inputs: dict[str, Any]) -> list[str]:
                seen.append(inputs)
                return [*self.tool.parts(), "-c", "true"]

        _execute(
            _Spy(),
            ExecuteInput(inputs={"dataset": ["/one.csv"]}, execute_dir=str(tmp_path)),
        )
        assert seen == [{"dataset": "/one.csv"}]

    def test_sequential_invocations_accumulate_in_one_log(self, tmp_path):
        """log_mode='a': a unit's per-artifact runs share one unit log."""
        log_path = str(tmp_path / "tool_output.log")
        for message in ("first", "second"):
            _execute(
                _EchoTool(params=_EchoTool.Params(message=message)),
                ExecuteInput(execute_dir=str(tmp_path), log_path=log_path),
            )
        log = (tmp_path / "tool_output.log").read_text()
        assert "first" in log
        assert "second" in log

    def test_run_command_called_with_env_cwd_log_stream(self, tmp_path):
        """The primitive threads environment, cwd, log, and streaming through."""
        op = _EchoTool()
        execute_input = ExecuteInput(
            execute_dir=str(tmp_path),
            log_path=str(tmp_path / "tool_output.log"),
        )
        environment = IdentityCommandEnvironment()
        with patch("artisan.execution.compute.prepared.run_command") as mock_run:
            _execute(op, execute_input, environment=environment)
        mock_run.assert_called_once_with(
            environment,
            op.execute_command({}),
            cwd=str(tmp_path),
            log_path=execute_input.log_path,
            log_mode="a",
            sensitive_values=(),
        )

    def test_native_function_router_rejects_unselected_command(
        self, tmp_path: Path
    ) -> None:
        with pytest.raises(ValueError, match="selected prepared software adapter"):
            LocalExecuteRouter().route_execute(
                _EchoTool(), [ExecuteInput(execute_dir=str(tmp_path))], str(tmp_path)
            )


class TestInvokeFlagOp:
    """run_function_as_command form: generated argv with raw (list-shaped) inputs."""

    def test_run_command_receives_op_run_argv_with_raw_inputs(self, tmp_path):
        """No unwrap for flag-ops — the JSON embeds the list shape."""
        with patch("artisan.execution.compute.prepared.run_command") as mock_run:
            result = _execute(
                _FlagOp(),
                ExecuteInput(
                    inputs={"dataset": ["/one.csv"]}, execute_dir=str(tmp_path)
                ),
            )
        assert result is None
        argv = mock_run.call_args.args[1]
        assert argv[:3] == ["artisan", "op", "run"]
        assert argv[3] == f"{_FlagOp.__module__}:_FlagOp"
        assert json.loads(argv[argv.index("--inputs") + 1]) == {"dataset": ["/one.csv"]}

    def test_non_serializable_input_raises_naming_role(self, tmp_path):
        """The argv builder enforces the file-paths contract loudly."""
        with pytest.raises(TypeError, match="dataset"):
            _execute(
                _FlagOp(),
                ExecuteInput(inputs={"dataset": object()}, execute_dir=str(tmp_path)),
            )


class TestInvokeFunctionOp:
    """Function form: the slot body runs in-process."""

    def test_passthrough_return_value(self, tmp_path):
        op = _FunctionOp()
        execute_input = ExecuteInput(inputs={"key": "value"}, execute_dir=str(tmp_path))
        assert _execute(op, execute_input) == {"echo": {"key": "value"}}

    def test_exception_propagates(self, tmp_path):
        operation = MagicMock()
        operation.is_command_op.return_value = False
        operation.execute_function.side_effect = RuntimeError("boom")
        with pytest.raises(RuntimeError, match="boom"):
            _execute(operation, ExecuteInput(execute_dir=str(tmp_path)))
