"""Run-wide ordering, cancellation and empty-input stops for submitted steps."""

from __future__ import annotations

import contextvars
import threading
from collections.abc import Callable
from concurrent.futures import Executor, Future
from contextlib import suppress
from functools import partial

from artisan.orchestration._creator_step import CreatorStep
from artisan.orchestration._curator_step import CuratorStep
from artisan.orchestration.engine.pipeline_inputs import FrozenPipelineInputs
from artisan.orchestration.engine.pipeline_submission import CapturedStepRequest
from artisan.orchestration.step_future import StepFuture
from artisan.schemas.execution.worker_ownership import OwnershipState
from artisan.schemas.orchestration.output_reference import StepSource
from artisan.schemas.orchestration.step_result import StepResult
from artisan.utils.command_supervisor import CommandOwnershipError


class RunSteps:
    """State shared by the manager and steps running on its serial queue."""

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.attempts: dict[str, CreatorStep | CuratorStep] = {}
        self.futures: dict[str, StepFuture] = {}
        self.cancelled = threading.Event()
        self.stopped = False

    def submit(self, step: CreatorStep | CuratorStep, pool: Executor) -> StepFuture:
        """Record pending, capture ordinary creator plans, and queue one attempt."""
        identity = step.record.step_run_id
        with self.lock, step.lock:
            if step.future is not None:
                msg = "A step can only be submitted once"
                raise RuntimeError(msg)
            pending = step.tracker.create_attempt(step.record)
            try:
                if isinstance(step, CreatorStep):
                    source = step.source
                    if isinstance(source, CapturedStepRequest):
                        plan = (
                            None if source.inputs.raw_paths == () else source.compile()
                        )
                    else:
                        plan = source.plan
                    execute = partial(step.execute, self, plan=plan)
                else:
                    execute = partial(step.execute, self)
                step.future = pool.submit(
                    contextvars.copy_context().run, self._execute, step, execute
                )
            except Exception as error:
                step.future = Future()
                failure = (
                    step.fail_before_admission(error)
                    if isinstance(step, CreatorStep)
                    else step.finish_failure(error)
                )
                self._settled(step, failure)
                step.future.set_result(failure)
            future = StepFuture(
                pending.step_number,
                pending.step_name,
                pending.output_roles,
                pending.output_types,
                step.future,
                lambda: step.tracker.current_state(identity).status,
                source=StepSource(
                    store=step.tracker.committer.store_identity, step_run_id=identity
                ),
                attempts_reader=step.dispatched_attempts
                if isinstance(step, CreatorStep)
                else tuple,
            )
            self.attempts[identity] = step
            self.futures[identity] = future
            return future

    @staticmethod
    def _execute(
        step: CreatorStep | CuratorStep, execute: Callable[[], StepResult]
    ) -> StepResult:
        if step.progress:
            step.progress.start()
        try:
            result = execute()
        except BaseException:
            if step.progress:
                step.progress.unsettled()
            raise
        RunSteps._settled(step, result)
        return result

    @staticmethod
    def _settled(step: CreatorStep | CuratorStep, result: StepResult) -> None:
        if step.progress:
            selected = None
            if isinstance(step, CreatorStep):
                selected, step.results.completed_source = (
                    step.results.completed_source,
                    None,
                )
            with suppress(Exception):
                step.progress.settle(result, selected, step.tracker.committer)

    def wait_to_start(
        self, step: CreatorStep | CuratorStep, inputs: FrozenPipelineInputs
    ) -> StepResult | None:
        """Wait for dependencies and return a persisted skip if the run stopped."""
        with self.lock:
            predecessors = tuple(
                self.futures[identity]
                for identity in inputs.dependency_step_run_ids
                if identity in self.futures
            )
            earlier = tuple(
                attempt
                for attempt in self.attempts.values()
                if attempt.record.step_number < step.record.step_number
            )
        self.check_cancellation(step)
        for predecessor in predecessors:
            predecessor.result()
            self.check_cancellation(step)
        if any(
            attempt.ownership_state() == OwnershipState.UNKNOWN for attempt in earlier
        ):
            msg = "An earlier pipeline worker still has unresolved ownership"
            raise CommandOwnershipError(msg)
        with self.lock:
            if self.stopped:
                self.check_cancellation(step)
                return step.tracker.skip_pending(
                    step.record.step_run_id, reason="pipeline_stopped"
                )
        return None

    def check_cancellation(self, step: CreatorStep | CuratorStep) -> None:
        if self.cancelled.is_set():
            step.cancel()
        step.check_cancelled()

    def stop_for_empty_inputs(self, step: CreatorStep | CuratorStep) -> StepResult:
        with self.lock:
            self.check_cancellation(step)
            result = step.tracker.skip_pending(
                step.record.step_run_id, reason="empty_inputs"
            )
            self.stopped = True
            return result
