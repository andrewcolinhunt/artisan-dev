"""Run scientific creator phases on admitted artifacts without store access."""

from __future__ import annotations

import os
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import CancelledError
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Self

from fsspec import AbstractFileSystem

from artisan.execution.compute.base import ExecuteRouter
from artisan.execution.context.sandbox import create_sandbox, output_snapshot
from artisan.execution.exceptions import AssignmentExecutionError
from artisan.execution.inputs.materialization import (
    materialize_captured_inputs,
    materialize_captured_references,
    requires_materialization,
)
from artisan.execution.lineage.validation import (
    validate_artifacts_match_specs,
    validate_lineage_completeness,
    validate_lineage_integrity,
)
from artisan.execution.progress import report_progress
from artisan.execution.recording.commands import sanitize_diagnostic
from artisan.execution.recording.tool_output import _read_tool_output
from artisan.execution.scientific_failure import scientific_phase
from artisan.execution.transport.log_constants import TOOL_OUTPUT_FILENAME
from artisan.execution.utils import finalize_artifacts
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.base.per_artifact import PerArtifact
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.execution.artifact_result import ArtifactResult
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    FrozenInputContext,
    PostprocessInput,
    PreprocessInput,
)
from artisan.utils.command_supervisor import (
    CommandOwnershipError,
    check_command_scope,
    close_command_scope,
)
from artisan.utils.timing import phase_timer
from artisan.utils.traceback import format_error


@dataclass(frozen=True)
class InvocationPaths:
    """Local directories for one lifecycle, retained by its enclosing owner."""

    sandbox: str | None = None
    preprocess: str | None = None
    execute: str | None = None
    postprocess: str | None = None
    materialized: str | None = None
    log: str | None = None
    files: str | None = None

    @classmethod
    def create(cls, root: Path, *, files_enabled: bool = True) -> Self:
        """Create isolated phase directories without requiring a durable file root."""
        sandbox, preprocess, execute, postprocess = create_sandbox(str(root))
        materialized = root / "materialized_inputs"
        materialized.mkdir(exist_ok=True)
        files = root / "files_outputs" if files_enabled else None
        if files is not None:
            files.mkdir(exist_ok=True)
        return cls(
            sandbox=sandbox,
            preprocess=preprocess,
            execute=execute,
            postprocess=postprocess,
            materialized=str(materialized),
            log=str(root / TOOL_OUTPUT_FILENAME),
            files=str(files) if files is not None else None,
        )


class PostprocessFailure(Exception):
    """Report an operation's unsuccessful postprocess result."""


class ExecuteFailure(Exception):
    """Keep the original execution cause and available command output."""

    def __init__(self, error: str, tool_output: str | None = None) -> None:
        super().__init__(error)
        self.tool_output = tool_output


def invoke_operation(
    operation: OperationDefinition,
    context: FrozenInputContext,
    *,
    paths: InvocationPaths,
    execute_router: ExecuteRouter,
    batch_size: int,
    materialization_references: Mapping[str, Mapping[str, Artifact]],
    step_number: int | None = None,
    fs: AbstractFileSystem | None = None,
    timings: dict[str, float] | None = None,
) -> ArtifactResult:
    """Run the shared scientific phases within caller-supplied paths and scope."""
    timings = {} if timings is None else timings
    with execute_router.context():
        check_command_scope()
        if operation._kind() != "creator":
            msg = "Scientific invocation supports creator operations only"
            raise ValueError(msg)
        if batch_size < 1:
            msg = "An admitted invocation must have a positive batch size"
            raise ValueError(msg)
        _validate_operation_outputs(type(operation))
        _validate_captured_context(operation, context)
        setup_elapsed = timings.get("setup", 0.0)
        emit_progress = _should_emit_framework_progress()
        with phase_timer("setup", timings):
            if emit_progress:
                report_progress("setup")
            _materialize_inputs(
                operation, context, paths.materialized, materialization_references, fs
            )
        timings["setup"] += setup_elapsed

        with phase_timer("preprocess", timings), scientific_phase("preprocess"):
            if emit_progress:
                report_progress("preprocess")
            values = operation.preprocess(
                PreprocessInput(preprocess_dir=paths.preprocess, _context=context)
            )
        check_command_scope()
        calls = _prepare_execute_calls(
            values,
            paths,
            batch_size,
            per_artifact=operation.per_artifact_dispatch,
            metadata={
                "external_integrity": _external_integrity_metadata(context.artifacts)
            },
        )
        with phase_timer("execute", timings):
            if emit_progress:
                report_progress("execute")
            completed_calls = _execute_calls(operation, calls, execute_router, paths)
        check_command_scope()
        with phase_timer("postprocess", timings):
            if emit_progress:
                report_progress("postprocess")
            memory_outputs, file_outputs = _collect_execute_results(completed_calls)
            with scientific_phase("postprocess"):
                result = operation.postprocess(
                    PostprocessInput(
                        file_outputs=file_outputs,
                        memory_outputs=memory_outputs,
                        _context=context,
                        step_number=step_number,
                        postprocess_dir=paths.postprocess,
                        files_dir=paths.files,
                    )
                )
                if not result.success:
                    raise PostprocessFailure(result.error or "Postprocess failed")
            close_command_scope()
            return _finalize_outputs(operation, result, context, step_number, fs)


def _materialize_inputs(
    operation: OperationDefinition,
    context: FrozenInputContext,
    directory: str | None,
    materialization_references: Mapping[str, Mapping[str, Artifact]],
    fs: AbstractFileSystem | None,
) -> None:
    references = dict(materialization_references)
    for (role, index), captured in context.references.items():
        config_id = context.artifacts[role][index].artifact_id
        assert config_id is not None
        references[config_id] = captured
    artifacts = {role: list(values) for role, values in context.artifacts.items()}
    needs_files = requires_materialization(artifacts, operation.inputs, references)
    if directory is None and needs_files:
        msg = "Operation materialization requires work_dir"
        raise ValueError(msg)
    if any(artifact.is_draft for values in artifacts.values() for artifact in values):
        msg = "Invocation inputs must be finalized artifacts"
        raise ValueError(msg)
    if directory is not None:
        materialize_captured_inputs(
            artifacts,
            operation.inputs,
            directory,
            references,
            fs=fs,
        )
        typed_references = materialize_captured_references(
            artifacts,
            operation.inputs,
            directory,
            references,
            fs=fs,
        )
        for (role, index), captured in context.references.items():
            config_id = context.artifacts[role][index].artifact_id
            assert config_id is not None
            for artifact_id, artifact in captured.items():
                if not artifact.EXTERNAL_REFERENCE:
                    artifact.materialized_path = typed_references[config_id][
                        artifact_id
                    ].materialized_path


def _prepare_execute_calls(
    values: dict[str, Any],
    paths: InvocationPaths,
    batch_size: int,
    *,
    per_artifact: bool,
    metadata: dict[str, Any],
) -> list[ExecuteInput]:
    if not per_artifact:
        values = {
            key: list(value) if isinstance(value, PerArtifact) else value
            for key, value in values.items()
        }
        return [
            ExecuteInput(
                inputs=values,
                execute_dir=paths.execute,
                log_path=paths.log,
                metadata=metadata,
                files_dir=paths.files,
            )
        ]
    calls = []
    for index in range(batch_size):
        execute_dir = (
            os.path.join(paths.execute, f"artifact_{index}")
            if paths.execute is not None
            else None
        )
        if execute_dir is not None:
            os.makedirs(execute_dir, exist_ok=True)
        files_dir = (
            os.path.join(paths.files, f"artifact_{index}") if paths.files else None
        )
        if files_dir is not None:
            os.makedirs(files_dir, exist_ok=True)
        calls.append(
            ExecuteInput(
                inputs=split_prepared_inputs(values, index, batch_size),
                execute_dir=execute_dir,
                log_path=paths.log,
                metadata=metadata,
                files_dir=files_dir,
            )
        )
    return calls


def _execute_calls(
    operation: OperationDefinition,
    calls: list[ExecuteInput],
    execute_router: ExecuteRouter,
    paths: InvocationPaths,
) -> list[tuple[str | None, Any]]:
    """Run the calls in order and propagate cancellation or uncertain cleanup first."""
    try:
        raw_results = execute_router.route_execute(
            operation,
            calls,
            paths.sandbox,
        )
    except (AssignmentExecutionError, CommandOwnershipError, CancelledError):
        raise
    except Exception as exc:
        commands_closed = close_command_scope(exc)
        error = sanitize_diagnostic(format_error(exc))
        if hasattr(exc, "stdout") and exc.stdout:
            tail = "\n".join(exc.stdout.splitlines()[-30:])
            error += f"\n--- tool stdout (last 30 lines) ---\n{tail}"
        tool_output = _read_tool_output(paths.log) if commands_closed else None
        raise ExecuteFailure(error, tool_output=tool_output) from exc
    for result in raw_results:
        if isinstance(result, CommandOwnershipError):
            raise result
    failures = [r for r in raw_results if isinstance(r, Exception)]
    if failures:
        for failure in failures:
            if isinstance(failure, CancelledError):
                raise failure
        if all(isinstance(failure, AssignmentExecutionError) for failure in failures):
            raise failures[0]
        commands_closed = close_command_scope(failures[0])
        msg = (
            f"{len(failures)}/{len(raw_results)} artifact executions "
            f"failed; first: {format_error(failures[0])}"
        )
        raise ExecuteFailure(
            msg,
            tool_output=(_read_tool_output(paths.log) if commands_closed else None),
        ) from failures[0]
    return [
        (call.execute_dir, result)
        for call, result in zip(calls, raw_results, strict=True)
    ]


def _collect_execute_results(
    completed_calls: Iterable[tuple[str | None, Any]],
) -> tuple[Any, list[str]]:
    """Collect each call's files and return values in dispatch order."""
    file_outputs: list[str] = []
    per_artifact_results = []
    for directory, result in completed_calls:
        per_artifact_results.append(result)
        if directory is not None:
            file_outputs.extend(output_snapshot(directory))

    if not per_artifact_results or all(r is None for r in per_artifact_results):
        return None, file_outputs

    if all(isinstance(r, dict) for r in per_artifact_results):
        merged: dict[str, Any] = {}
        for key in per_artifact_results[0]:
            values = [r[key] for r in per_artifact_results if key in r]
            if all(isinstance(v, list) for v in values):
                merged[key] = [item for v in values for item in v]
            else:
                merged[key] = values
        return merged, file_outputs

    return per_artifact_results, file_outputs


def _finalize_outputs(
    operation: OperationDefinition,
    result: ArtifactResult,
    context: FrozenInputContext,
    step_number: int | None,
    fs: AbstractFileSystem | None,
) -> ArtifactResult:
    with scientific_phase("output_validation"):
        validate_artifacts_match_specs(result.artifacts, operation.outputs)
        validate_lineage_integrity(
            result.lineage,
            {
                role: [
                    context.ref(role, index=index).artifact_id
                    for index in range(len(values))
                ]
                for role, values in context.artifacts.items()
            },
            result.artifacts,
            operation.outputs,
            invocation_id=context.invocation_id,
        )
        validate_lineage_completeness(
            result.artifacts, operation.outputs, result.lineage
        )
        if step_number is not None:
            for values in result.artifacts.values():
                for artifact in values:
                    if artifact.is_draft:
                        artifact.origin_step_number = step_number
        finalized = finalize_artifacts(result.artifacts)
    for values in finalized.values():
        for artifact in values:
            if artifact.EXTERNALLY_BACKED:
                artifact.verify_external_content(fs=fs)
    return result.model_copy(update={"artifacts": finalized})


def _validate_captured_context(
    operation: OperationDefinition,
    context: FrozenInputContext,
) -> None:
    """Require every declared contextual dependency before calling operation code."""
    for role, artifacts in context.artifacts.items():
        spec = operation.inputs.get(role)
        if spec is None:
            continue
        for index, _artifact in enumerate(artifacts):
            for kind in spec.with_associated:
                if (role, index, kind) not in context.associations:
                    msg = "Associated type was not captured for this input occurrence"
                    raise ValueError(msg)
            if spec.resolve_references and (role, index) not in context.references:
                msg = "Config input has no captured reference context"
                raise ValueError(msg)


def _external_integrity_metadata(
    artifacts: Mapping[str, Sequence[Artifact]],
) -> dict[str, dict[str, object]]:
    """Return digest contracts for directly transported external URIs."""
    contracts: dict[str, dict[str, object]] = {}
    for artifact_list in artifacts.values():
        for artifact in artifact_list:
            path = artifact.materialized_path
            if not artifact.EXTERNALLY_BACKED or not path or "://" not in path:
                continue
            contract = {
                "content_digest": getattr(artifact, "content_hash", None),
                "size_bytes": getattr(artifact, "size_bytes", None),
            }
            previous = contracts.setdefault(path, contract)
            if previous != contract:
                msg = f"Conflicting integrity metadata for external input {path!r}"
                raise ValueError(msg)
    return contracts


def split_prepared_inputs(
    prepared_inputs: dict[str, Any],
    index: int,
    batch_size: int,
) -> dict[str, Any]:
    """Extract per-artifact inputs at the given index.

    Per-artifact data MUST be wrapped in ``PerArtifact(...)`` in
    preprocess; the framework slices the wrapper at ``index`` and re-wraps
    the item in a single-element list (preserves the list interface that
    operations expect when iterating inputs). Raw lists pass through
    unchanged as shared data regardless of length.

    Args:
        prepared_inputs: Output from ``operation.preprocess()``.
        index: Artifact index within the unit.
        batch_size: Number of artifacts in the unit. Used to validate
            ``PerArtifact`` lengths.

    Returns:
        Dict with per-artifact values at ``index``, where ``PerArtifact``
        values are sliced and wrapped in a single-element list.

    Raises:
        ValueError: If a ``PerArtifact`` value's length does not match
            ``batch_size``.
    """
    result: dict[str, Any] = {}
    for key, value in prepared_inputs.items():
        if isinstance(value, PerArtifact):
            if len(value) != batch_size:
                msg = (
                    f"PerArtifact({key!r}) has length {len(value)} but "
                    f"batch_size is {batch_size}."
                )
                raise ValueError(msg)
            result[key] = [value[index]]
        else:
            result[key] = value
    return result


def _should_emit_framework_progress() -> bool:
    """Avoid overwriting parent callback progress during in-process callbacks."""
    from artisan.execution.callback_router import is_inside_callback

    return not is_inside_callback()


def _validate_operation_outputs(operation_class: type) -> None:
    """Raise ValueError if the operation class has no outputs declared."""
    if getattr(operation_class, "outputs", None) is None:
        msg = (
            f"{operation_class.__name__} must define outputs. "
            "Add a ClassVar like: outputs: ClassVar[dict[str, OutputSpec]] = {}"
        )
        raise ValueError(msg)
