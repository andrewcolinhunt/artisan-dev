"""Project controller observations into live progress and settled step summaries."""

from __future__ import annotations

import logging
import time
from collections import Counter
from collections.abc import Iterable
from contextlib import suppress
from datetime import datetime
from threading import Lock

from artisan.orchestration._display_failures import (
    FailureSummary,
    failure_cause,
    summarize_failures,
    verified_log_path,
)
from artisan.orchestration._run_output import RunOutput, StepRow
from artisan.schemas.execution.assignment import DeliveryIdentity
from artisan.schemas.execution.cache_reuse import CacheReuse
from artisan.schemas.execution.progress import UnitProgress
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationStatus,
    StepDisposition,
    StepStatus,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.step_result_plan import StepResultPlan
from artisan.utils.configuration_secrets import safe_text

_LOG = logging.getLogger(__name__)


class StepProgress:
    """Observe one attempt independently of the result and worker lifetimes."""

    def __init__(
        self, record: StepStartRecord, output: RunOutput | None, run_id: str
    ) -> None:
        self.name = safe_text(record.step_name)
        self.number = record.step_number
        self.attempt = record.step_run_id
        self.run_id = run_id
        self.output = output
        self.started = time.monotonic()
        self.total: int | None = None
        self.slots: dict[int, str] = {}
        self.counts: Counter[str] = Counter()
        self.activity = "preparing"
        self.first_message = ""
        self.first_delivery: DeliveryIdentity | None = None
        self.curator_log: tuple[str, datetime] | None = None
        self.cancelling = False
        self.reuse: CacheReuse | None = None
        # Runner whose unrecorded software rules out reusing this step later.
        self.unrecorded_runner: str | None = None
        self._active_progress: dict[int, UnitProgress] = {}
        self._lock = Lock()

    def start(self) -> None:
        self.started = time.monotonic()
        if self.output:
            with suppress(Exception):
                self.output.start(self.row)

    def row(self) -> StepRow:
        with self._lock:
            detail = ""
            if self.total is not None:
                detail = f"{len(self.slots):,} / {self.total:,} units finished"
                if self.counts["failed"]:
                    detail += f" · {self.counts['failed']:,} failed"
                if self.counts["reused"]:
                    detail += f" · {self.counts['reused']:,} reused"
                if self._active_progress:
                    primary = self._active_progress[min(self._active_progress)]
                    phase_detail = safe_text(primary.phase)
                    if primary.current is not None and primary.total is not None:
                        phase_detail += f" ({primary.current:,}/{primary.total:,})"
                    elif primary.current is not None:
                        phase_detail += f" ({primary.current:,})"
                    detail += f" · {phase_detail}"
            return StepRow(
                self.number,
                self.name,
                "cancellation requested" if self.cancelling else self.activity,
                f"{time.monotonic() - self.started:.1f}s",
                detail,
                FailureSummary(step_error=self.first_message),
            )

    def observe(self, index: int, status: str) -> None:
        if self.output:
            with self._lock:
                old = self.slots.get(index)
                if old:
                    self.counts[old] -= 1
                self.slots[index] = status
                self.counts[status] += 1
                self._active_progress.pop(index, None)

    def observe_progress(self, index: int, progress: UnitProgress) -> None:
        """Record the latest bounded diagnostic heartbeat for one active unit."""
        if self.output:
            with self._lock:
                if index not in self.slots:
                    self._active_progress[index] = progress

    def failure(
        self,
        error: str,
        index: int | None = None,
        delivery: DeliveryIdentity | None = None,
        *,
        step_error: bool = False,
    ) -> None:
        if self.output is None:
            return
        if index is not None:
            self.observe(index, "failed")
        with self._lock:
            if self.first_message:
                return
            cause = failure_cause(error)
            self.first_delivery = delivery
            label = cause.label() if cause else "cause details unavailable"
            example = cause.example if cause else None
            if not example and index is not None:
                example = f"unit {index}"
            self.first_message = (
                ("Step error: " if step_error else "First failure observed: ")
                + (f"{example[:120]} · " if example else "")
                + label
            )
        with suppress(Exception):
            self.output.notice(self.first_message)

    def settle(
        self,
        result: StepResult,
        selected: tuple[str, StepResultPlan] | None,
        committer: RetainedCommitter,
    ) -> None:
        if result.status not in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
            self.unrecorded_runner = None
        failures = FailureSummary()
        if result.failed_count or result.status == StepStatus.FAILED:
            pointer = f"Run {safe_text(self.run_id)} · step attempt {self.attempt}"
            cause = (
                failure_cause(result.error or "") if result.failed_count <= 1 else None
            )
            if self.output and self.curator_log:
                execution_id, started = self.curator_log
                pointer += f" · execution {execution_id}"
                with suppress(Exception):
                    path = verified_log_path(committer, execution_id, started)
                    if path:
                        pointer = f"First failure log: {path}"
            failures = FailureSummary(
                step_error=cause.label() if cause else "Failure details unavailable",
                pointer=pointer,
            )
            if selected and result.failed_count:
                with suppress(Exception):
                    source_run, plan = selected
                    failures = summarize_failures(
                        plan, source_run, self.first_delivery, committer
                    )
        detail = ""
        if result.total_count:
            detail = f"{result.succeeded_count:,} succeeded"
            if result.failed_count:
                detail += f", {result.failed_count:,} failed"
        ingested = result.metadata.get("files_ingested")
        if (
            type(ingested) is int
            and ingested >= 0
            and result.status == StepStatus.SUCCEEDED
        ):
            detail = f"{ingested:,} files ingested"
        if result.disposition == StepDisposition.CACHE_HIT:
            detail = " · ".join(filter(None, [detail, "reused from cache"]))
        elif self.counts["reused"]:
            detail += f" · {self.counts['reused']:,} reused"
        if self.reuse and result.disposition != StepDisposition.CACHE_HIT:
            detail = " · ".join(filter(None, [detail, self.reuse.describe()]))
        if result.status == StepStatus.SKIPPED:
            detail = safe_text(
                str(result.metadata.get("skip_reason", "")).replace("_", " ")
            )
        if result.cancellation_status == CancellationStatus.UNKNOWN:
            detail = " · ".join(filter(None, [detail, "worker cleanup unconfirmed"]))
        elapsed = (
            "" if result.duration_seconds is None else f"{result.duration_seconds:.1f}s"
        )
        row = StepRow(
            self.number, self.name, result.status.value, elapsed, detail, failures
        )
        with suppress(Exception):
            _LOG.info("%s", row.text(), extra={"run_summary": True})
        if self.output:
            with suppress(Exception):
                self.output.settled(row)
        self.slots.clear()
        self._active_progress.clear()

    def unsettled(self) -> None:
        if self.output:
            with suppress(Exception):
                self.output.settled(
                    StepRow(
                        self.number,
                        self.name,
                        "could not settle",
                        detail=f"step attempt {self.attempt}",
                    )
                )


def software_notices(runners: Iterable[str | None]) -> list[str]:
    """Say once per runner how many steps it keeps from being reused later."""
    notices = []
    for runner, count in Counter(name for name in runners if name).items():
        steps = f"{count} {'step' if count == 1 else 'steps'}"
        if runner == "local":
            reason = "`LocalRunner()` does not record its software"
            remedy = "Use `LocalRunner(environment=...)` to enable reuse."
        else:
            reason = f"the `{runner}` runner does not record its software"
            remedy = "Give it a prepared environment to enable reuse."
        notices.append(f"{steps} cannot be reused later, because {reason}. {remedy}")
    return notices


def run_footer(
    name: str,
    results: list[StepResult],
    *,
    success: bool,
    elapsed: float,
    prior: int,
    unrecorded_runners: Iterable[str | None] = (),
) -> str:
    counts = Counter(result.status.value for result in results)
    outcome = "succeeded" if success else "finished with errors"
    if not results:
        outcome = "finished with no steps"
    clock = " this session" if prior else ""
    footer = f"Pipeline {safe_text(name)} {outcome} in {elapsed:.1f}s{clock}"
    totals = ", ".join(
        f"{n} {'step' if n == 1 else 'steps'} {status}" for status, n in counts.items()
    )
    if totals:
        footer += f"\n{totals}"
    if prior:
        footer += f" · {prior} prior {'step' if prior == 1 else 'steps'}"
    return "\n".join([footer, *software_notices(unrecorded_runners)])
