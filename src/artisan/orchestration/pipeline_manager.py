"""Pipeline coordination over admitted execution."""

from __future__ import annotations

import json
import logging
import tempfile
import time
import weakref
from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from threading import Lock
from types import TracebackType
from typing import Literal, TypedDict, overload
from uuid import uuid4

import polars as pl
from fsspec.implementations.local import LocalFileSystem
from fsspec.utils import get_protocol

from artisan.composites.base.called_operations import CalledOperation
from artisan.composites.base.compiler import Definition, Parameters
from artisan.composites.base.snapshots import runtime_defined_outputs
from artisan.errors import PersistenceIntegrityError
from artisan.execution.assignment_transport import (
    AssignmentDispatch,
    PipelineDispatch,
)
from artisan.orchestration._run_display import StepProgress, run_footer
from artisan.orchestration._run_output import RunOutput
from artisan.orchestration._step_queue import RunSteps
from artisan.orchestration._unit_step import UnitStep
from artisan.orchestration.engine.current_outputs import read_exact_step_outputs
from artisan.orchestration.engine.pipeline_inputs import (
    FrozenPipelineInputs,
    PipelineInputs,
    normalize_pipeline_inputs,
    raw_path_input_role,
    validate_pipeline_input_contract,
)
from artisan.orchestration.engine.pipeline_recovery import recover_pipeline_results
from artisan.orchestration.engine.pipeline_signals import (
    PipelineSignalRegistration,
    reconcile_pipeline_signals,
    register_pipeline_signals,
)
from artisan.orchestration.engine.pipeline_submission import (
    CapturedStepRequest,
    freeze_submission,
)
from artisan.orchestration.engine.retained_run_status import list_retained_runs
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.orchestration.engine.stored_settings import (
    parameter_settings,
    refuse_credentials,
)
from artisan.orchestration.runners.assignment import (
    AssignmentRunner,
    ManagedWorkerRunner,
    RunnerSession,
)
from artisan.orchestration.runners.curator import CuratorRunner
from artisan.orchestration.runners.local import LocalRunner
from artisan.orchestration.step_future import StepFuture
from artisan.registry import bootstrap_applications
from artisan.schemas.artifact.external import validate_persistable_uri
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.enums import CachePolicy, FailurePolicy, GroupByStrategy, TablePath
from artisan.schemas.execution.assignment import AssignmentAttempt
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.execution.worker_ownership import OwnershipState
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.operation_config.tool_spec import ToolSpec
from artisan.schemas.orchestration.output_reference import OutputReference, StepSource
from artisan.schemas.orchestration.pipeline_config import PipelineConfig
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationAcknowledgement,
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.retained_reader import StoredArtifact
from artisan.storage.core.step_history import (
    decode_step_state,
    dynamic_output_roles,
    find_step_attempt,
    latest_steps_by_position,
    read_step_history,
    select_current_steps,
    select_named_step,
)
from artisan.storage.core.table_schemas import require_registered_tables
from artisan.storage.io.ownership_resolution import (
    is_valid_ownership_resolution,
    read_all_ownership_resolutions,
)
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_store import (
    create_retained_store,
    open_retained_store,
    require_local_storage,
)
from artisan.storage.io.seal_adoption import summarize_step_units
from artisan.utils.application_modules import (
    require_application_modules,
    resolve_application_modules,
)
from artisan.utils.command_supervisor import CommandOwnershipError
from artisan.utils.configuration_secrets import safe_text, sensitive_environment
from artisan.utils.logging import RunLogSession, bind_run_log, configure_default_logging
from artisan.utils.path import uri_join, uri_parent

logger = logging.getLogger(__name__)


class _StepSummary(TypedDict):
    step_number: int
    step_name: str
    status: str
    skip_reason: str | None
    total: int
    succeeded: int
    failed: int
    duration_seconds: float | None


class _PipelineSummary(TypedDict):
    pipeline_name: str
    pipeline_run_id: str
    total_steps: int
    steps: list[_StepSummary]
    overall_success: bool


def _wirable_state(rows: pl.DataFrame, state: StepState) -> StepState:
    """Return the attempt's state that lists the output roles steps can wire to.

    Declared roles come from the pending state, because a step without usable
    output clears them. Dynamic curator roles exist only on completion.
    """
    if dynamic_output_roles(state.compute_options_json):
        return state
    pending = rows.filter(
        (pl.col("step_run_id") == state.step_run_id) & (pl.col("state_sequence") == 0)
    ).row(0, named=True)
    return decode_step_state(pending)


def _close_run_log(session: RunLogSession) -> None:
    with suppress(Exception):
        session.close()


def _close_runner_sessions_finalizer(sessions: dict[type, RunnerSession]) -> None:
    for session in tuple(sessions.values()):
        with suppress(Exception):
            session.close()


@dataclass(frozen=True)
class _PipelineDefaults:
    name: str
    runner_name: str
    requires_instance: bool

    def options(self) -> dict[str, str | bool]:
        return {
            "pipeline_name": self.name,
            "pipeline_default_step_runner": self.runner_name,
            "pipeline_default_runner_requires_instance": self.requires_instance,
        }


class PipelineManager:
    """Own finite submissions, explicit store creation and selected-run recovery."""

    _steps: RunSteps
    _pool: ThreadPoolExecutor
    _next_step: int
    _closed: bool
    _signals: PipelineSignalRegistration | None

    def run(
        self,
        definition: Definition,
        *,
        inputs: PipelineInputs = None,
        params: Parameters = None,
        called_operations: Mapping[str, CalledOperation] | None = None,
        step_runner: AssignmentRunner | None = None,
        runner_resources: RunnerResources | Mapping[str, object] | None = None,
        batch_strategy: BatchStrategy | Mapping[str, object] | None = None,
        group_by: GroupByStrategy | None = None,
        tool: ToolSpec | Mapping[str, object] | None = None,
        skip_cache: bool | None = None,
        cache_policy: CachePolicy | None = None,
        failure_policy: FailurePolicy | None = None,
        name: str | None = None,
    ) -> StepResult:
        """Run an operation or composite step and wait for its result.

        Accepts the same inputs, scientific parameters, and execution overrides as
        :meth:`submit`. Definition defaults apply unless supplied fields override
        them. A composite is one submitted boundary; these options do not create
        separate child steps.

        Returns:
            The terminal result, with source-bound output references usable by
            subsequent steps or another run in the same store. Check its status:
            ordinary operation failure is recorded in the result rather than
            raised solely because the failure policy is FAIL_FAST.

        Raises:
            TypeError: If the definition, parameter, or option shape is invalid.
            ValueError: If input or execution configuration is invalid.
            RuntimeError: If the pipeline is closed.
            CommandOwnershipError: If worker ownership is unresolved.
        """
        return self.submit(
            definition,
            inputs=inputs,
            params=params,
            called_operations=called_operations,
            step_runner=step_runner,
            runner_resources=runner_resources,
            batch_strategy=batch_strategy,
            group_by=group_by,
            tool=tool,
            skip_cache=skip_cache,
            cache_policy=cache_policy,
            failure_policy=failure_policy,
            name=name,
        ).result()

    def submit(
        self,
        definition: Definition,
        *,
        inputs: PipelineInputs = None,
        params: Parameters = None,
        called_operations: Mapping[str, CalledOperation] | None = None,
        step_runner: AssignmentRunner | None = None,
        runner_resources: RunnerResources | Mapping[str, object] | None = None,
        batch_strategy: BatchStrategy | Mapping[str, object] | None = None,
        group_by: GroupByStrategy | None = None,
        tool: ToolSpec | Mapping[str, object] | None = None,
        skip_cache: bool | None = None,
        cache_policy: CachePolicy | None = None,
        failure_policy: FailurePolicy | None = None,
        name: str | None = None,
    ) -> StepFuture:
        """Submit an operation or composite and return a nonblocking step handle.

        Caller parameters and input references are captured before this method
        returns. References from this manager's pending steps are waited on during
        execution. References from other runs in the same store must already be
        terminal with resolved worker ownership. Submission does not prepare
        software or transfer ownership of another run's workers.

        Args:
            definition: Operation or composite definition class.
            inputs: Named artifact streams or output references. Ingestion also
                accepts raw paths. Omitted roles use declared fixed artifact defaults.
            params: Scientific parameters as a mapping or the definition's Params.
            called_operations: Configuration-selected creator calls and fixed settings.
            step_runner: Placement runner. None uses the pipeline default.
            runner_resources: Worker resource patch over definition defaults.
            batch_strategy: Unit partitioning and worker-packing patch.
            group_by: Scientific grouping override. None keeps the default.
            tool: Command-root tool patch; unavailable for composite roots.
            skip_cache: Force computation when true. None uses the pipeline default.
            cache_policy: Cache selection policy. None uses the pipeline default.
            failure_policy: Unit failure policy. None uses the pipeline default.
            name: Step display name. None uses the definition's name.

        Returns:
            A future with source-bound output references for downstream wiring.
            Its result records ordinary operation failures through StepResult.status.

        Raises:
            TypeError: If the definition, parameter, or option shape is invalid.
            ValueError: If roles, types, source store, or source readiness are invalid.
            RuntimeError: If the pipeline is closed.
            CommandOwnershipError: If worker ownership is unresolved.
        """
        runner = self.runner if step_runner is None else step_runner
        with self._log_context(), self._steps.lock:
            if self._closed:
                msg = "Pipeline coordinator is closed"
                raise RuntimeError(msg)
            request = freeze_submission(
                definition,
                inputs=normalize_pipeline_inputs(
                    inputs,
                    store_identity=self._committer.store_identity,
                    raw_path_role=raw_path_input_role(definition),
                ),
                params=params,
                called_operations=called_operations,
                runner_resources=runner_resources,
                batch_strategy=batch_strategy,
                group_by=group_by,
                tool=tool,
                skip_cache=self.skip_cache if skip_cache is None else skip_cache,
                cache_policy=self.cache_policy
                if cache_policy is None
                else cache_policy,
                failure_policy=failure_policy or self.failure_policy,
            )
            request.recorder._learn_json(self._dispatch.storage)
            request.recorder.add_sensitive_data(
                sensitive_environment(
                    self._dispatch.runtime_env, self._dispatch.public_runtime_env
                )
            )
            validate_pipeline_input_contract(
                request.inputs,
                request.definition.inputs,
                runtime_defined_inputs=getattr(
                    request.definition, "runtime_defined_inputs", False
                ),
            )
            self._validate_external_sources(request.inputs)
            if request.is_curator and not isinstance(runner, CuratorRunner):
                msg = (
                    "Curator operations require a CuratorRunner; "
                    f"got {type(runner).__name__}"
                )
                raise TypeError(msg)
            record = _start_record(
                request,
                self._next_step,
                runner.name,
                self._defaults,
                self._dispatch.application_modules,
                name,
            )
            step = UnitStep(
                record,
                source=request,
                tracker=self._tracker,
                runner=runner,
                dispatch=self._unit_dispatch(),
                storage=self._dispatch.storage,
                runner_session=self._session_for_runner(runner),
            )
            return self._queue_step(step)

    def _session_for_runner(self, runner: AssignmentRunner) -> RunnerSession | None:
        if not isinstance(runner, ManagedWorkerRunner):
            return None
        key = type(runner)
        session = self._runner_sessions.get(key)
        if session is None:
            session = runner.create_pipeline_session()
            self._runner_sessions[key] = session
        return session

    def close_idle_workers(self) -> None:
        """Close idle warm workers retained by runner sessions without closing this run."""
        with self._steps.lock:
            sessions = tuple(self._runner_sessions.values())
        for session in sessions:
            session.close_idle()

    def _close_runner_sessions(self) -> None:
        with self._steps.lock:
            sessions = tuple(self._runner_sessions.values())
        errors: list[Exception] = []
        for session in sessions:
            try:
                session.close()
            except Exception as error:
                errors.append(error)
        if not errors and all(
            session.ownership_state() == OwnershipState.CLOSED for session in sessions
        ):
            self._session_finalizer.detach()
        if errors:
            msg = "Failed to close runner worker sessions"
            raise ExceptionGroup(msg, errors)

    def _unit_dispatch(self) -> AssignmentDispatch:
        return self._dispatch.for_assignments()

    def _queue_step(self, execution: UnitStep) -> StepFuture:
        """Retain one controller under this manager's run and cleanup ownership."""
        with self._log_context(), self._steps.lock:
            if self._closed:
                msg = "Pipeline coordinator is closed"
                raise RuntimeError(msg)
            if (
                execution.tracker.committer is not self._committer
                or execution.tracker._pipeline_run_id != self.config.pipeline_run_id
                or execution.dispatch != self._unit_dispatch()
            ):
                msg = "Execution controller belongs to another pipeline owner"
                raise ValueError(msg)
            record = execution.record
            if (
                record.step_run_id in self._steps.attempts
                or record.step_number in self._step_run_ids
            ):
                msg = "Pipeline position already has a submitted execution"
                raise ValueError(msg)
            if self._output:
                with suppress(Exception):
                    self._output.open()
            execution.progress = StepProgress(
                record, self._output, self.config.pipeline_run_id
            )
            future = self._steps.submit(execution, self._pool)
            self._step_run_ids[record.step_number] = record.step_run_id
            self._next_step = max(self._next_step, record.step_number + 1)
            if self._signals is None:
                self._signals = register_pipeline_signals(self)
            return future

    def _validate_external_sources(self, inputs: FrozenPipelineInputs) -> None:
        """Reject unavailable sources that this manager cannot wait on or close."""
        foreign = set(inputs.dependency_step_run_ids) - self._steps.futures.keys()
        if not foreign:
            return
        _, attempts = read_step_history(self._committer)
        selected = {
            state.step_run_id: state
            for state in attempts
            if state.step_run_id in foreign
        }
        missing = foreign - selected.keys()
        if missing:
            msg = f"Output references select unknown step attempts: {sorted(missing)}"
            raise ValueError(msg)
        for state in selected.values():
            if state.cancellation_status in {
                CancellationStatus.REQUESTED,
                CancellationStatus.UNKNOWN,
            }:
                msg = f"Source step {state.step_run_id} has unresolved worker ownership"
                raise CommandOwnershipError(msg)
            if state.status not in TERMINAL_STEP_STATUSES:
                msg = (
                    f"Source step {state.step_run_id} belongs to another controller and "
                    "is not ready; wait for its result before submitting this step"
                )
                raise ValueError(msg)

    def __init__(self) -> None:
        msg = "Use PipelineManager.create() or PipelineManager.resume()"
        raise TypeError(msg)

    @classmethod
    def _open_run(
        cls,
        committer: RetainedCommitter,
        dispatch: PipelineDispatch,
        config: PipelineConfig,
        runner: AssignmentRunner,
        defaults: _PipelineDefaults | None = None,
        *,
        display: bool = True,
    ) -> PipelineManager:
        manager = object.__new__(cls)
        manager._initialize_run(
            committer, dispatch, config, runner, defaults, display=display
        )
        return manager

    def _initialize_run(
        self,
        committer: RetainedCommitter,
        dispatch: PipelineDispatch,
        config: PipelineConfig,
        runner: AssignmentRunner,
        defaults: _PipelineDefaults | None,
        *,
        display: bool,
    ) -> None:
        pipeline_run_id = config.pipeline_run_id
        if not pipeline_run_id.strip():
            msg = "Pipeline coordination requires an explicit run identity"
            raise ValueError(msg)
        if (committer.delta_root, committer.files_root) != (
            dispatch.delta_root,
            dispatch.files_root,
        ):
            msg = "Worker dispatch and controller must use the same store roots"
            raise ValueError(msg)
        if committer.writer is not None:
            committer.writer.rename(_writer_name(pipeline_run_id))
        self._committer = committer
        self._dispatch = dispatch
        self._tracker = RetainedStepTracker(committer, pipeline_run_id)
        _, all_attempts = read_step_history(committer)
        attempts = [
            state for state in all_attempts if state.pipeline_run_id == pipeline_run_id
        ]
        resolutions = read_all_ownership_resolutions(committer.delta_root, committer.fs)
        unresolved = [
            state
            for state in sorted(
                attempts, key=lambda item: (item.step_number, item.timestamp)
            )
            if state.status in {StepStatus.PENDING, StepStatus.RUNNING}
            or (
                state.cancellation_status == CancellationStatus.UNKNOWN
                and not is_valid_ownership_resolution(
                    resolutions.get(state.step_run_id), state
                )
            )
        ]
        if unresolved:
            msg = _unfinished_ownership_message(
                committer,
                unresolved,
                staging_root=dispatch.staging_root,
                adoption_skipped_no_lock=(
                    config.recover_staging
                    and committer.writer is not None
                    and not committer.writer.lock_held
                ),
            )
            raise PersistenceIntegrityError(msg)
        states = latest_steps_by_position(attempts)
        self.runner = runner
        self._config = config
        self._defaults = defaults or _PipelineDefaults(
            config.name, runner.name, not _bare_local(runner)
        )
        self.failure_policy = config.failure_policy
        self.skip_cache = config.skip_cache
        self.cache_policy = config.cache_policy
        self._step_run_ids = {state.step_number: state.step_run_id for state in states}
        self._next_step = max(self._step_run_ids, default=-1) + 1
        self._steps = RunSteps()
        self._closed = False
        self._summary: _PipelineSummary | None = None
        self._finalize_lock = Lock()
        self._signals = None
        self._log_session: RunLogSession | None = None
        self._log_finalizer: (
            weakref.finalize[[RunLogSession], PipelineManager] | None
        ) = None
        self._runner_sessions: dict[type, RunnerSession] = {}
        self._session_finalizer = weakref.finalize(
            self, _close_runner_sessions_finalizer, self._runner_sessions
        )
        self._pool = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="artisan-pipeline"
        )
        self._output: RunOutput | None = None
        self._started = time.monotonic()
        self._prior_steps = len(states)
        self._log_identity = str(uuid4())
        self._configure_logging(display)

    def _configure_logging(self, display: bool) -> None:
        try:
            console = configure_default_logging()
            if display and console is not None:
                self._output = RunOutput(
                    safe_text(self.config.name),
                    safe_text(self.config.pipeline_run_id),
                    console,
                )
            if self._config.storage.is_local:
                session = RunLogSession(
                    uri_join(uri_parent(self._config.delta_root), "logs"),
                    self._config.pipeline_run_id,
                )
                self._log_session = session
                self._log_identity = session.session_id
                self._log_finalizer = weakref.finalize(self, _close_run_log, session)
        except Exception:
            with suppress(Exception):
                logger.warning("Could not configure pipeline logging", exc_info=True)

    def _log_context(self) -> AbstractContextManager[None]:
        return bind_run_log(self._log_identity, self._output is not None)

    def _close_log_session(self) -> None:
        if self._log_finalizer is not None:
            self._log_finalizer()

    @classmethod
    def create(
        cls,
        name: str,
        delta_root: str,
        staging_root: str,
        *,
        working_root: str | None = None,
        files_root: str | None = None,
        default_step_runner: AssignmentRunner | Literal["local"] = "local",
        storage: StorageConfig | None = None,
        failure_policy: FailurePolicy = FailurePolicy.CONTINUE,
        cache_policy: CachePolicy = CachePolicy.ALL_SUCCEEDED,
        skip_cache: bool = False,
        preserve_staging: bool = False,
        preserve_working: bool = False,
        recover_staging: bool = True,
        application_modules: Sequence[str] | None = None,
        display: bool = True,
    ) -> PipelineManager:
        """Create a run without preparing software or recovering unrelated work.

        The run holds the store until ``close()``, ``finalize()`` or the end of a
        ``with`` block. Another process that writes to it is refused with
        ``StoreInUseError``; other pipelines in this process can use it too. A
        pipeline that is never closed holds the store until it and its step
        handles are garbage collected or the process ends.

        Set ``display=False`` to disable automatic run progress in the terminal
        and notebooks. Diagnostic logging follows the configured handlers.

        Only the built-in ``local`` name can construct a runner. External
        providers and configured local workers are supplied as live instances.
        ``recover_staging`` is retained as run configuration; selected recovery
        occurs only when resuming an existing run.
        """
        runner = _resolve_runner(default_step_runner)
        run_id = f"{name}_{datetime.now(UTC):%Y%m%d_%H%M%S}_{uuid4().hex[:8]}"
        config = PipelineConfig(
            name=name,
            pipeline_run_id=run_id,
            delta_root=delta_root,
            staging_root=staging_root,
            working_root=working_root
            if working_root is not None
            else tempfile.gettempdir(),
            files_root=files_root,
            default_step_runner=runner.name,
            storage=storage or StorageConfig(),
            failure_policy=failure_policy,
            cache_policy=cache_policy,
            skip_cache=skip_cache,
            preserve_staging=preserve_staging,
            preserve_working=preserve_working,
            recover_staging=recover_staging,
            application_modules=resolve_application_modules(application_modules),
        )
        dispatch = _factory_dispatch(config)
        bootstrap_applications(config.application_modules, purpose="pipeline startup")
        committer = create_retained_store(
            config.delta_root,
            dispatch.files_root,
            fs=config.storage.filesystem(),
            storage_options=config.storage.delta_storage_options(),
            writer=_writer_name(run_id),
        )
        with committer.close_on_failure():
            return cls._open_run(committer, dispatch, config, runner, display=display)

    @classmethod
    def resume(
        cls,
        delta_root: str,
        staging_root: str,
        *,
        pipeline_run_id: str | None = None,
        name: str | None = None,
        working_root: str | None = None,
        files_root: str | None = None,
        default_step_runner: AssignmentRunner | Literal["local"] | None = None,
        storage: StorageConfig | None = None,
        failure_policy: FailurePolicy = FailurePolicy.CONTINUE,
        cache_policy: CachePolicy = CachePolicy.ALL_SUCCEEDED,
        skip_cache: bool = False,
        preserve_staging: bool = False,
        preserve_working: bool = False,
        recover_staging: bool = True,
        application_modules: Sequence[str] | None = None,
        display: bool = True,
    ) -> PipelineManager:
        """Restore exact run defaults and recover or adopt interrupted work.

        Resuming holds the store against other processes in the same way as
        :meth:`create`. When ``recover_staging=True`` and this process holds the
        OS writer lock, unfinished running steps whose cancellation status is unset
        have verified seals adopted from ``staging_root`` and publish once all
        units settle; steps strictly queued behind a newly finished running step
        are closed as ``SKIPPED`` (``skip_reason="controller_interrupted"``).
        Resubmitted steps receive the next step numbers (``max(step_number) + 1``),
        which :meth:`output` resolves to the highest position.

        Note that ``flock`` protects against concurrent controllers only when the
        store filesystem enforces locks across every node that accesses the store.
        A filesystem that accepts ``flock`` locally on each machine cannot prevent
        a controller on another node from still running; verify shared-filesystem
        locking before resuming from a different host.

        Caller-authorized application modules are registered before schema checks;
        recorded names never grant import authority. Every historical attempt is
        checked before recovery. Remaining pending, running or ``UNKNOWN``
        ownership prevents new submissions, even when hidden by a newer attempt at
        the same position. Set ``display=False`` to disable automatic run progress
        for this session. A display-name override does not change the original
        durable pipeline name.
        """
        config = PipelineConfig(
            name=name if name is not None else "resume",
            pipeline_run_id=pipeline_run_id or "",
            delta_root=delta_root,
            staging_root=staging_root,
            working_root=working_root
            if working_root is not None
            else tempfile.gettempdir(),
            files_root=files_root,
            storage=storage or StorageConfig(),
            failure_policy=failure_policy,
            cache_policy=cache_policy,
            skip_cache=skip_cache,
            preserve_staging=preserve_staging,
            preserve_working=preserve_working,
            recover_staging=recover_staging,
            application_modules=resolve_application_modules(application_modules),
        )
        dispatch = _factory_dispatch(config)
        bootstrap_applications(config.application_modules, purpose="pipeline resume")
        committer = open_retained_store(
            config.delta_root,
            dispatch.files_root,
            fs=config.storage.filesystem(),
            storage_options=config.storage.delta_storage_options(),
            writer=_writer_name(pipeline_run_id)
            if pipeline_run_id
            else "a run that is being resumed",
        )
        with committer.close_on_failure():
            _, attempts = read_step_history(committer)
            current = select_current_steps(attempts, pipeline_run_id)
            if not current:
                msg = "No step attempts found for the selected pipeline run"
                raise ValueError(msg)
            run_id = current[0].pipeline_run_id
            _require_run_artifact_types_registered(committer, run_id, current)
            committer.create_type_tables()
            defaults = _recorded_defaults(
                [state for state in attempts if state.pipeline_run_id == run_id],
                config.application_modules,
            )
            runner = _restore_runner(defaults, default_step_runner)
            config = config.model_copy(
                update={
                    "name": name if name is not None else defaults.name,
                    "pipeline_run_id": run_id,
                    "default_step_runner": runner.name,
                }
            )
            if recover_staging:
                recover_pipeline_results(
                    committer,
                    pipeline_run_id=run_id,
                    staging_root=config.staging_root,
                    preserve_staging=preserve_staging,
                )
            return cls._open_run(
                committer, dispatch, config, runner, defaults, display=display
            )

    @property
    def config(self) -> PipelineConfig:
        """Return current display and runtime configuration, separate from evidence."""
        return self._config

    @property
    def pipeline_run_id(self) -> str:
        """Return this pipeline run's unique identifier."""
        return self.config.pipeline_run_id

    @property
    def current_step(self) -> int:
        """Return the next submitted logical step number."""
        with self._steps.lock:
            return self._next_step

    @property
    def log_path(self) -> str | None:
        """Return this session's local log path, including after the sink closes."""
        return self._log_session.path if self._log_session else None

    def list_runs(self) -> pl.DataFrame:
        """Read all pipeline runs in this store with a fresh lifecycle proof.

        Uses this manager's existing store binding. The result has the same
        columns and ordering as :func:`artisan.orchestration.list_runs`.
        """
        return list_retained_runs(self._committer)

    def _snapshot(self) -> tuple[pl.DataFrame, list[StepState]]:
        rows, attempts = read_step_history(self._committer)
        states = select_current_steps(attempts, self._config.pipeline_run_id)
        return rows, states

    def _results(self) -> list[StepResult]:
        rows, states = self._snapshot()
        return [
            self._bound_result(rows, state)
            for state in states
            if state.status in TERMINAL_STEP_STATUSES
        ]

    def _bound_result(self, rows: pl.DataFrame, state: StepState) -> StepResult:
        return state.to_step_result()._bind_source(
            StepSource(
                store=self._committer.store_identity, step_run_id=state.step_run_id
            ),
            declared_outputs=_wirable_state(rows, state).output_types,
        )

    def get_step(
        self, step_number: int, *, pipeline_run_id: str | None = None
    ) -> StepResult:
        """Read a saved step result from this manager's store.

        The result retains its selected attempt when wired into another step,
        even if the source run later retries that position. Lookup does not
        resume the source run or take ownership of its workers.

        Args:
            step_number: Nonnegative logical step position, not a sequence index.
            pipeline_run_id: Source run ID. None selects this manager's run.

        Returns:
            The latest attempt at that position as a terminal result. Failed
            attempts are returned for inspection, without selecting an older
            success. Its output references already identify their source store.

        Raises:
            ValueError: If the position/run is invalid or missing, or the selected
                attempt is still pending or running.
        """
        if type(step_number) is not int or step_number < 0:
            msg = "step_number must be a nonnegative integer"
            raise ValueError(msg)
        run_id = (
            self.config.pipeline_run_id if pipeline_run_id is None else pipeline_run_id
        )
        if not run_id.strip():
            msg = "pipeline_run_id must be a nonempty string"
            raise ValueError(msg)
        rows, attempts = read_step_history(self._committer)
        states = select_current_steps(attempts, run_id)
        selected = next(
            (state for state in states if state.step_number == step_number), None
        )
        if selected is None:
            msg = f"Run {run_id!r} has no step at position {step_number}"
            raise ValueError(msg)
        if selected.status not in TERMINAL_STEP_STATUSES:
            msg = f"Step {step_number} in run {run_id!r} is not ready; wait for its result"
            raise ValueError(msg)
        return self._bound_result(rows, selected)

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}(name={self._config.name!r}, "
            f"steps={len(self)}, delta_root={self._config.delta_root!r})"
        )

    def __str__(self) -> str:
        results = self._results()
        if not results:
            return f"Pipeline '{self._config.name}': no steps executed"
        succeeded = sum(
            result.status in {StepStatus.SUCCEEDED, StepStatus.SKIPPED}
            for result in results
        )
        status = (
            "all succeeded"
            if succeeded == len(results)
            else f"{succeeded}/{len(results)} succeeded"
        )
        return f"Pipeline '{self._config.name}': {len(results)} steps, {status}"

    def __len__(self) -> int:
        """Return the number of current terminal step results."""
        return len(self._results())

    def __iter__(self) -> Iterator[StepResult]:
        """Iterate over one verified snapshot in logical step order."""
        return iter(self._results())

    @overload
    def __getitem__(self, index: int) -> StepResult: ...

    @overload
    def __getitem__(self, index: slice) -> list[StepResult]: ...

    def __getitem__(self, index: int | slice) -> StepResult | list[StepResult]:
        """Index terminal results by sequence position, not durable step number."""
        return self._results()[index]

    def __bool__(self) -> bool:
        """Return whether the nonempty terminal sequence all succeeded or skipped."""
        results = self._results()
        return bool(results) and all(
            result.status in {StepStatus.SUCCEEDED, StepStatus.SKIPPED}
            for result in results
        )

    def __contains__(self, step_name: str) -> bool:
        """Return whether a current terminal step has this display name."""
        return any(result.step_name == step_name for result in self._results())

    def output(
        self, name: str, role: str, *, step_number: int | None = None
    ) -> OutputReference:
        """Select an output from a named step in this run.

        The reference retains the exact selected attempt and source store. It can
        be used in another run in the same store once the source is ready. Static
        declarations remain usable before completion and after failure; actual
        input resolution still checks availability. Dynamic curator roles require
        completion.

        Args:
            name: Step display name. Repeated names select the highest current position.
            role: Declared output role to select.
            step_number: Optional logical position to disambiguate repeated names.

        Returns:
            A source-bound reference suitable for a downstream step's inputs.

        Raises:
            ValueError: If the named step or output role is unavailable.
        """
        rows, states = self._snapshot()
        selected = select_named_step(states, name, step_number=step_number)
        if selected is None:
            msg = f"No current step named {name!r} with step_number={step_number!r}"
            raise ValueError(msg)
        selected = _wirable_state(rows, selected)
        if role not in selected.output_roles:
            msg = f"Output role {role!r} not available for step {name!r}"
            raise ValueError(msg)
        return OutputReference(
            source=StepSource(
                store=self._committer.store_identity, step_run_id=selected.step_run_id
            ),
            role=role,
            artifact_type=selected.output_types.get(role) or ArtifactTypes.ANY,
        )

    @overload
    def artifact_ids(self, step_or_ref: OutputReference) -> list[str]: ...

    @overload
    def artifact_ids(
        self,
        step_or_ref: StepResult | StepFuture | str | int,
        role: str,
        *,
        step_number: int | None = None,
    ) -> list[str]: ...

    def artifact_ids(
        self,
        step_or_ref: OutputReference | StepResult | StepFuture | str | int,
        role: str | None = None,
        *,
        step_number: int | None = None,
    ) -> list[str]:
        """Return committed accepted artifact IDs for one step output without hydrating payloads.

        Accepts an ``OutputReference``, ``StepResult``, ``StepFuture``, step name
        (``str``), or logical step number (``int``). Pending futures owned by this
        manager are awaited before reading IDs. IDs are returned in deduplicated
        unit/emission order. Usable both while the pipeline is open and after
        ``finalize()`` or ``close()``.

        Args:
            step_or_ref: Target output reference, step result/future, step name,
                or logical step number.
            role: Required output role name unless ``step_or_ref`` is an
                ``OutputReference``.
            step_number: Optional step number to disambiguate repeated step names
                when ``step_or_ref`` is a ``str``.

        Returns:
            Deduplicated committed artifact IDs in deterministic emission order.
            Returns ``[]`` for ``SKIPPED`` steps or ``SUCCEEDED``/``PARTIAL`` steps
            with zero accepted outputs for the declared role.

        Raises:
            TypeError: If ``step_or_ref`` is not a supported type (including ``bool``).
            ValueError: If arguments are contradictory, the step belongs to another
                store, the step is unknown, nonterminal, ``FAILED``, or ``CANCELLED``,
                or the requested output role is unavailable.
        """
        step_run_id, target_role, role_validated = self._resolve_artifact_id_target(
            step_or_ref, role, step_number=step_number
        )
        view = FixedStoreView(self._committer, self._committer.capture_snapshot())
        attempt = find_step_attempt(view, step_run_id)
        if attempt is None:
            msg = f"Unknown step attempt {step_run_id!r}"
            raise ValueError(msg)
        if attempt.state.status not in TERMINAL_STEP_STATUSES:
            msg = (
                f"Step {attempt.state.step_number} ({attempt.state.step_name}) "
                "is not ready; wait for its result"
            )
            raise ValueError(msg)
        if attempt.state.status in {StepStatus.FAILED, StepStatus.CANCELLED}:
            msg = (
                f"Step {attempt.state.step_number} ({attempt.state.step_name}) ended with "
                f"status {attempt.state.status.value!r} and produced no accepted outputs"
            )
            raise ValueError(msg)
        if attempt.state.status == StepStatus.SKIPPED:
            if not role_validated and not dynamic_output_roles(
                attempt.state.compute_options_json
            ):
                wirable = _wirable_state(attempt.rows, attempt.state)
                if target_role not in wirable.output_roles:
                    msg = (
                        f"Output role {target_role!r} not available for skipped step "
                        f"{attempt.state.step_number} ({attempt.state.step_name})"
                    )
                    raise ValueError(msg)
            return []
        outputs = read_exact_step_outputs(
            self._committer, step_run_id, view=view, recorded=True
        )
        group = next((g for g in outputs.outputs if g.role == target_role), None)
        if group is None:
            if target_role in outputs.state.output_roles:
                return []
            msg = (
                f"Step {attempt.state.step_number} ({attempt.state.step_name}) "
                f"has no output role {target_role!r}"
            )
            raise ValueError(msg)
        ids: list[str] = []
        for item in group.occurrences:
            aid = (
                item.identity[0]
                if isinstance(item, StoredArtifact)
                else item.artifact.artifact_id
            )
            if aid is not None:
                ids.append(aid)
        return list(dict.fromkeys(ids))

    def _resolve_artifact_id_target(
        self,
        step_or_ref: OutputReference | StepResult | StepFuture | str | int,
        role: str | None,
        *,
        step_number: int | None,
    ) -> tuple[str, str, bool]:
        if isinstance(step_or_ref, OutputReference):
            if role is not None or step_number is not None:
                msg = "role and step_number cannot be combined with an OutputReference"
                raise ValueError(msg)
            if step_or_ref.source.store != self._committer.store_identity:
                msg = "Output reference belongs to a different store"
                raise ValueError(msg)
            with self._steps.lock:
                future = self._steps.futures.get(step_or_ref.source.step_run_id)
            if future is not None:
                future.result()
            return step_or_ref.source.step_run_id, step_or_ref.role, False
        if isinstance(step_or_ref, StepFuture):
            target_role = _require_nonempty_role(role)
            if step_number is not None:
                msg = "step_number cannot be combined with a StepFuture"
                raise ValueError(msg)
            return self._resolve_step_result_target(step_or_ref.result(), target_role)
        if isinstance(step_or_ref, StepResult):
            target_role = _require_nonempty_role(role)
            if step_number is not None:
                msg = "step_number cannot be combined with a StepResult"
                raise ValueError(msg)
            return self._resolve_step_result_target(step_or_ref, target_role)
        if isinstance(step_or_ref, str):
            target_role = _require_nonempty_role(role)
            rows, states = self._snapshot()
            selected = select_named_step(states, step_or_ref, step_number=step_number)
            if selected is None:
                msg = (
                    f"No current step named {step_or_ref!r} "
                    f"with step_number={step_number!r}"
                )
                raise ValueError(msg)
            with self._steps.lock:
                future = self._steps.futures.get(selected.step_run_id)
            if future is not None:
                return self._resolve_step_result_target(future.result(), target_role)
            if selected.status not in TERMINAL_STEP_STATUSES:
                msg = (
                    f"Step {selected.step_number} ({selected.step_name}) "
                    "is not ready; wait for its result"
                )
                raise ValueError(msg)
            return self._resolve_step_result_target(
                self._bound_result(rows, selected), target_role
            )
        if type(step_or_ref) is int:
            if step_or_ref < 0:
                msg = "step_number must be a nonnegative integer"
                raise ValueError(msg)
            target_role = _require_nonempty_role(role)
            if step_number is not None:
                msg = "step_number cannot be passed alongside an integer step selector"
                raise ValueError(msg)
            with self._steps.lock:
                owned_id = self._step_run_ids.get(step_or_ref)
                future = (
                    self._steps.futures.get(owned_id) if owned_id is not None else None
                )
            result = (
                future.result() if future is not None else self.get_step(step_or_ref)
            )
            return self._resolve_step_result_target(result, target_role)
        msg = (
            "Expected OutputReference, StepResult, StepFuture, str, or int; "
            f"got {type(step_or_ref).__name__}"
        )
        raise TypeError(msg)

    def _resolve_step_result_target(
        self, result: StepResult, target_role: str
    ) -> tuple[str, str, bool]:
        if result._source is None:
            msg = (
                "StepResult is not bound to a source store; "
                "load it with pipeline.get_step()"
            )
            raise ValueError(msg)
        if result._source.store != self._committer.store_identity:
            msg = "StepResult belongs to a different store"
            raise ValueError(msg)
        if result.step_run_id != result._source.step_run_id:
            msg = "StepResult does not match its bound source attempt"
            raise ValueError(msg)
        if result.status in {StepStatus.FAILED, StepStatus.CANCELLED}:
            msg = (
                f"Step {result.step_number} ({result.step_name}) ended with "
                f"status {result.status.value!r} and produced no accepted outputs"
            )
            raise ValueError(msg)
        ref = result.output(target_role)
        return ref.source.step_run_id, ref.role, True

    def cancel_unit(self, attempt: AssignmentAttempt) -> CancellationAcknowledgement:
        """Cancel one dispatched unit by its exact admitted identity."""
        if self._committer.closed:
            return CancellationAcknowledgement(
                CancellationStatus.REJECTED, "This pipeline is closed"
            )
        with self._steps.lock:
            execution = self._steps.attempts.get(attempt.assignment.step_run_id)
        if not isinstance(execution, UnitStep):
            return CancellationAcknowledgement(
                CancellationStatus.REJECTED,
                "This pipeline does not own the selected unit",
            )
        return execution.cancel_unit(attempt)

    def cancel(self) -> tuple[CancellationAcknowledgement, ...]:
        """Fence every pending/running controller without cancelling its Python future."""
        with self._steps.lock:
            self._steps.cancelled.set()
            executions = tuple(self._steps.attempts.values())
            sessions = tuple(self._runner_sessions.values())
        acknowledgements = []
        errors = []
        with self._log_context():
            with suppress(Exception):
                logger.warning(
                    "Pipeline '%s': cancellation requested", self.config.name
                )
            for execution in executions:
                try:
                    acknowledgements.append(execution.cancel())
                except Exception as error:
                    errors.append(error)
            for session in sessions:
                try:
                    session.close_idle()
                except Exception as error:
                    errors.append(error)
        if errors:
            msg = "Some pipeline cancellation requests failed"
            raise ExceptionGroup(msg, errors)
        return tuple(acknowledgements)

    def ownership_state(self) -> OwnershipState:
        """Include retained workers after their result futures have completed."""
        with self._steps.lock:
            attempts = tuple(self._steps.attempts.values())
            sessions = tuple(self._runner_sessions.values())
        states = [step.ownership_state() for step in attempts] + [
            session.ownership_state() for session in sessions
        ]
        if self._signals is not None and self._signals.unknown:
            return OwnershipState.UNKNOWN
        if OwnershipState.UNKNOWN in states:
            return OwnershipState.UNKNOWN
        return (
            OwnershipState.PENDING
            if OwnershipState.PENDING in states
            else OwnershipState.CLOSED
        )

    def close(self) -> None:
        """Wait for controllers, then let another process write to the store.

        Unresolved ownership raises, and the pipeline then keeps the store until
        a later close succeeds or this process ends.
        """
        try:
            with self._log_context():
                self._close_workers()
        finally:
            if self._output:
                with suppress(Exception):
                    self._output.close()
            self._close_log_session()

    def _close_workers(self) -> None:
        with self._steps.lock:
            self._closed = True
            futures = tuple(self._steps.futures.values())
        while not all(future.done() for future in futures):
            if self._signals is not None:
                self._signals.check_pending(waiting=True)
            time.sleep(0.02)
        self._pool.shutdown(wait=True, cancel_futures=False)
        try:
            if self._signals is not None:
                self._signals.drain_request()
        finally:
            self._close_runner_sessions()
        if self.ownership_state() != OwnershipState.CLOSED:
            msg = "Pipeline worker cleanup is unresolved; ownership remains retained"
            raise CommandOwnershipError(msg)
        try:
            if self._signals is not None:
                self._signals.release()
            reconcile_pipeline_signals()
        finally:
            if self.ownership_state() == OwnershipState.CLOSED:
                self._committer.close()
        if self.ownership_state() != OwnershipState.CLOSED:
            msg = "Pipeline worker cleanup changed during signal dispatch"
            raise CommandOwnershipError(msg)

    def finalize(self) -> _PipelineSummary:
        """Close owned work and summarize only a fully terminal current run.

        Closing releases the store as in :meth:`close`, including when the run
        turns out to have unfinished attempts.

        Successful finalization is idempotent. Unfinished durable attempts and
        unresolved workers remain errors; finalization never recovers a selection
        or synthesizes a result for a failed controller.
        """
        try:
            with self._finalize_lock, self._log_context():
                if self._summary is not None:
                    return self._summary
                self._close_workers()
                _, states = self._snapshot()
                for state in states:
                    if state.status not in TERMINAL_STEP_STATUSES:
                        future = self._steps.futures.get(state.step_run_id)
                        if future is not None:
                            future.result()
                        msg = "Pipeline has unfinished current attempts; recover explicitly"
                        raise PersistenceIntegrityError(msg)
                results = [state.to_step_result() for state in states]
                summary: _PipelineSummary = {
                    "pipeline_name": self.config.name,
                    "pipeline_run_id": self.config.pipeline_run_id,
                    "total_steps": len(results),
                    "steps": [
                        {
                            "step_number": result.step_number,
                            "step_name": result.step_name,
                            "status": result.status.value,
                            "skip_reason": result.skip_reason,
                            "total": result.total_count,
                            "succeeded": result.succeeded_count,
                            "failed": result.failed_count,
                            "duration_seconds": result.duration_seconds,
                        }
                        for result in results
                    ],
                    "overall_success": bool(results)
                    and all(
                        result.status in {StepStatus.SUCCEEDED, StepStatus.SKIPPED}
                        for result in results
                    ),
                }
                with suppress(Exception):
                    footer = run_footer(
                        self.config.name,
                        results,
                        success=summary["overall_success"],
                        elapsed=time.monotonic() - self._started,
                        prior=self._prior_steps,
                        unrecorded_runners=(
                            attempt.progress.unrecorded_runner
                            for attempt in self._steps.attempts.values()
                            if attempt.progress
                        ),
                    )
                    logger.info("%s", footer, extra={"run_summary": True})
                    if self._output:
                        self._output.open()
                        self._output.close(footer)
                self._summary = summary
                return summary
        except BaseException:
            if self._output:
                with suppress(Exception):
                    self._output.close(
                        "Pipeline finalization interrupted or unresolved"
                    )
            raise
        finally:
            self._close_log_session()

    def __enter__(self) -> PipelineManager:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        errors: list[BaseException] = []
        if exc_type is not None and not self._closed:
            try:
                self.cancel()
            except BaseException as error:
                errors.append(error)
        try:
            self.finalize()
        except BaseException as error:
            errors.append(error)
        if errors:
            msg = "Pipeline context cleanup failed"
            raise BaseExceptionGroup(
                msg, errors if exc_value is None else [exc_value, *errors]
            )


def _require_nonempty_role(role: str | None) -> str:
    if not isinstance(role, str) or not role.strip():
        msg = "role must be a nonempty string"
        raise ValueError(msg)
    return role


def _writer_name(pipeline_run_id: str) -> str:
    return f"run {pipeline_run_id!r}"


def _unfinished_ownership_message(
    committer: RetainedCommitter,
    unresolved: Sequence[StepState],
    *,
    staging_root: str,
    adoption_skipped_no_lock: bool,
) -> str:
    """Format an actionable PersistenceIntegrityError naming unfinished steps."""
    parts: list[str] = []
    commands: list[str] = []
    for state in unresolved:
        detail = f"step {state.step_number} '{state.step_name}' ({state.step_run_id}, status={state.status.value})"
        if state.status == StepStatus.RUNNING and state.total_units is not None:
            summary = summarize_step_units(committer, state)
            if state.cancellation_status is not None:
                detail += " with unresolved cancellation"
            elif summary.unsettled_indices:
                units = ", ".join(str(idx) for idx in summary.unsettled_indices)
                detail += f" with unsettled units [{units}]"
        elif state.status == StepStatus.RUNNING:
            detail += " without recorded units"
        elif state.cancellation_status == CancellationStatus.UNKNOWN:
            detail += " with cancellation_status=unknown"
        parts.append(detail)
        commands.append(
            f"artisan store abandon-step --delta-root {committer.delta_root} "
            f"--staging-root {staging_root} --step-run-id {state.step_run_id} "
            '--confirm-terminated --reason "<reason>"'
        )
    message = (
        "Resolve unfinished pipeline ownership before resuming submissions: "
        + "; ".join(parts)
        + "."
    )
    if adoption_skipped_no_lock:
        message += (
            " Sealed results were not adopted because the store filesystem "
            "does not support file locks."
        )
    message += " Confirm workers terminated, then run: " + " ; ".join(commands)
    return message


def _bare_local(runner: AssignmentRunner) -> bool:
    return type(runner) is LocalRunner and runner == LocalRunner()


def _resolve_runner(runner: AssignmentRunner | Literal["local"]) -> AssignmentRunner:
    selected: object = runner
    if isinstance(selected, str):
        if selected != "local":
            msg = "External runners require an explicit runtime instance"
            raise ValueError(msg)
        return LocalRunner()
    if not isinstance(selected, AssignmentRunner):
        msg = (
            "Pipeline runners must implement AssignmentRunner; "
            f"got {type(selected).__name__}"
        )
        raise TypeError(msg)
    name: object = selected.name
    if not isinstance(name, str) or not name.strip():
        msg = "Pipeline runners require a stable nonempty name"
        raise ValueError(msg)
    return selected


def _factory_dispatch(config: PipelineConfig) -> PipelineDispatch:
    if not config.name.strip():
        msg = "Pipeline name must be nonempty"
        raise ValueError(msg)
    require_local_storage(
        config.storage,
        roots=tuple(
            root
            for root in (config.delta_root, config.staging_root, config.files_root)
            if root is not None
        ),
    )
    backend_protocol = LocalFileSystem.protocol
    protocols = (
        (backend_protocol,) if isinstance(backend_protocol, str) else backend_protocol
    )
    for root in (config.delta_root, config.staging_root, config.files_root):
        if root is None or not root.strip():
            msg = "Pipeline storage requires nonempty Delta, staging and files roots"
            raise ValueError(msg)
        validate_persistable_uri(root)
        if get_protocol(root) not in protocols:
            msg = "Pipeline root protocol differs from the configured storage backend"
            raise ValueError(msg)
    assert config.files_root is not None
    return PipelineDispatch(
        config.delta_root,
        config.files_root,
        config.staging_root,
        config.storage,
        Path(config.working_root),
        application_modules=config.application_modules,
        preserve_working=config.preserve_working,
        preserve_staging=config.preserve_staging,
    )


_REQUIRED_DEFAULT_KEYS = (
    "pipeline_name",
    "pipeline_default_step_runner",
    "pipeline_default_runner_requires_instance",
)


def _recorded_defaults(
    states: Sequence[StepState], authorized_modules: tuple[str, ...]
) -> _PipelineDefaults:
    selected: _PipelineDefaults | None = None
    for state in states:
        options = json.loads(state.compute_options_json)
        if not isinstance(options, dict):
            msg = (
                f"Recorded pipeline options for step {state.step_number} "
                f"({state.step_run_id}) must be an object"
            )
            raise ValueError(msg)
        name = options.get("pipeline_name")
        runner = options.get("pipeline_default_step_runner")
        explicit = options.get("pipeline_default_runner_requires_instance")
        if (
            not isinstance(name, str)
            or not name.strip()
            or not isinstance(runner, str)
            or not runner.strip()
            or type(explicit) is not bool
            or (not explicit and runner != "local")
        ):
            missing = [key for key in _REQUIRED_DEFAULT_KEYS if key not in options]
            detail = (
                f"missing keys: {missing}"
                if missing
                else (
                    f"invalid values: pipeline_name={name!r}, "
                    f"pipeline_default_step_runner={runner!r}, "
                    f"pipeline_default_runner_requires_instance={explicit!r}"
                )
            )
            msg = (
                f"Recorded pipeline defaults are missing or invalid for "
                f"step {state.step_number} ({state.step_run_id}): {detail}"
            )
            raise ValueError(msg)
        require_application_modules(
            options.get("application_modules"), authorized_modules
        )
        current = _PipelineDefaults(name, runner, explicit)
        if selected is not None and current != selected:
            msg = (
                f"Recorded pipeline defaults differ across historical attempts "
                f"at step {state.step_number} ({state.step_run_id})"
            )
            raise ValueError(msg)
        selected = current
    assert selected is not None
    return selected


def _restore_runner(
    defaults: _PipelineDefaults,
    supplied: AssignmentRunner | Literal["local"] | None,
) -> AssignmentRunner:
    if defaults.requires_instance and (supplied is None or isinstance(supplied, str)):
        kind = (
            "configured LocalRunner"
            if defaults.runner_name == "local"
            else f"{defaults.runner_name!r} runner"
        )
        msg = (
            f"Resume requires an explicit matching {kind} instance via "
            f"default_step_runner=... (recorded runner: {defaults.runner_name!r})"
        )
        raise ValueError(msg)
    runner = _resolve_runner("local" if supplied is None else supplied)
    if runner.name != defaults.runner_name:
        msg = (
            f"Runtime runner name differs from the recorded pipeline default: "
            f"got {runner.name!r}, expected {defaults.runner_name!r} via "
            "default_step_runner=..."
        )
        raise ValueError(msg)
    if not defaults.requires_instance and not _bare_local(runner):
        msg = (
            "A bare local pipeline default cannot resume with configured software "
            "(pass default_step_runner='local' or LocalRunner())"
        )
        raise ValueError(msg)
    return runner


def _require_run_artifact_types_registered(
    committer: RetainedCommitter,
    pipeline_run_id: str,
    states: Sequence[StepState],
) -> None:
    """Fail before mutating the store if ``pipeline_run_id`` used an unregistered type."""
    registered = set(ArtifactTypeDef.get_all())
    unregistered_ids: set[str] = set()
    unregistered_types: set[str] = set()
    for state in states:
        for atype in state.output_types.values():
            if atype and atype != ArtifactTypes.ANY and atype not in registered:
                unregistered_types.add(atype)
    unit_ids = (
        committer.scan_table(TablePath.UNITS)
        .filter(pl.col("pipeline_run_id") == pipeline_run_id)
        .select("unit_id")
    )
    occ = (
        committer.scan_table(TablePath.PROVENANCE_OCCURRENCES)
        .join(unit_ids, on="unit_id", how="semi")
        .select("artifact_id", "artifact_type")
        .unique()
        .collect()
    )
    for aid, atype in occ.iter_rows():
        if atype not in registered:
            unregistered_types.add(atype)
            unregistered_ids.add(aid)
    if not unregistered_types:
        return
    registered_tables = {defn.table_path for defn in ArtifactTypeDef.get_all().values()}
    unregistered_tables = [
        t for t in committer._discover_content_tables() if t not in registered_tables
    ]
    matched: list[str] = []
    if unregistered_ids:
        for table_path in unregistered_tables:
            dt = committer.open_table(table_path)
            if dt is None or not dt.file_uris():
                continue
            found = (
                pl.scan_delta(dt)
                .filter(pl.col("artifact_id").is_in(sorted(unregistered_ids)))
                .select("artifact_id")
                .limit(1)
                .collect()
            )
            if not found.is_empty():
                matched.append(table_path)
    if matched:
        require_registered_tables(matched)
    for atype in sorted(unregistered_types):
        ArtifactTypeDef.get(atype)


def _start_record(
    request: CapturedStepRequest,
    step_number: int,
    runner_name: str,
    defaults: _PipelineDefaults,
    application_modules: tuple[str, ...],
    name: str | None,
) -> StepStartRecord:
    definition = request.definition
    recorder = request.recorder
    diagnostics = request.inputs.diagnostic_data()
    recorder._learn_json(diagnostics)
    recorder._learn_json(request.resources)
    recorder._learn_json(request.batch_strategy)
    refuse_credentials(
        [parameter_settings(definition.name, request.params_json)], recorder
    )
    return StepStartRecord(
        step_run_id=uuid4().hex,
        step_number=step_number,
        step_name=definition.name if name is None else name,
        operation_class=f"{definition.__module__}.{definition.__qualname__}",
        params_json=request.params_json,
        input_refs_json=json.dumps(recorder.sanitize_json(diagnostics)),
        compute_backend=runner_name,
        compute_options_json=json.dumps(
            {
                **defaults.options(),
                "application_modules": application_modules,
                "dynamic_output_roles": runtime_defined_outputs(definition),
                "cache_policy": CachePolicy(request.cache_policy).value,
                "failure_policy": FailurePolicy(request.failure_policy).value,
                "resources": recorder.sanitize_json(request.resources),
                "execution": recorder.sanitize_json(request.batch_strategy),
            }
        ),
        output_roles_json=json.dumps(sorted(definition.outputs)),
        output_types_json=json.dumps(
            {role: spec.artifact_type for role, spec in definition.outputs.items()}
        ),
    )
