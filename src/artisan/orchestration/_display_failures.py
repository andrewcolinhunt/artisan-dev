"""Compact failure evidence for the human run display."""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterable, Mapping
from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import datetime
from heapq import nsmallest

import polars as pl

from artisan.execution.exceptions import WORKER_OUTPUT_HEADING
from artisan.execution.recording.delivery_diagnostics import read_delivery_diagnostics
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.assignment import DeliveryIdentity
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.utils.configuration_secrets import safe_text
from artisan.utils.log_paths import failure_log_relative_path
from artisan.utils.path import uri_join, uri_parent

_LOCATION = re.compile(
    r"(?P<input>[^/\\:\n,]+\.csv)(?:, row \d+)?: (?P<cause>.+)", re.I
)
_EXCEPTION = re.compile(
    r"(?:[\w.]*Error|[\w.]*Exception|[\w.]*Warning|[\w.]*Exit|[\w.]*Interrupt): .+",
    re.ASCII,
)


def truncate_display_text(text: str, limit: int) -> str:
    """Truncate text cleanly at a word boundary with an ellipsis when over ``limit``."""
    if len(text) <= limit:
        return text
    if limit <= 1:
        return "…"[:limit]
    cutoff = limit - 1
    head = text[:cutoff]
    if text[cutoff].isspace():
        return head.rstrip() + "…"
    split = head.rfind(" ")
    if split > cutoff // 2:
        return head[:split].rstrip() + "…"
    return head.rstrip() + "…"


@dataclass(frozen=True)
class FailureCause:
    context: str
    message: str
    example: str | None

    def label(self) -> str:
        return truncate_display_text(f"{self.context}{self.message}", 240)


def failure_cause(error: str) -> FailureCause | None:
    """Extract a complete single-line cause from plain or framework traceback text."""
    if "[truncated]" in error:
        return None
    error = error.partition(f"\n{WORKER_OUTPUT_HEADING}\n")[0]
    context = ""
    if error.startswith("Call "):
        prefix, sep, message = error.partition(": ")
        if sep and "\n" not in prefix:
            context, error = prefix + ": ", message
    if "\n" in error:
        if not error.startswith("Traceback (most recent call last):"):
            return None
        error = error.rstrip().rsplit("\n", 1)[-1]
        if not _EXCEPTION.fullmatch(error):
            return None
    if not error or len(error) > 4096:
        return None
    exception, sep, detail = error.partition(": ")
    prefix = ""
    if sep and _EXCEPTION.fullmatch(error):
        prefix = exception + ": "
    else:
        detail = error
    location = _LOCATION.fullmatch(detail)
    example = safe_text(location["input"]) if location else None
    detail = location["cause"] if location else detail
    return FailureCause(safe_text(context), safe_text(prefix + detail), example)


def example_log(delivery: DeliveryIdentity, committer: RetainedCommitter) -> str | None:
    """Resolve at most one exact scientific failure diagnostic and its log."""
    diagnostic = read_delivery_diagnostics(
        delivery, delta_root=committer.delta_root, fs=committer.fs
    )
    if (
        diagnostic is None
        or diagnostic.outcome != "science"
        or diagnostic.cleanup != "closed"
    ):
        return None
    return verified_log_path(
        committer, delivery.delivery_id, diagnostic.timestamp_start
    )


def verified_log_path(
    committer: RetainedCommitter, execution_id: str, timestamp: datetime
) -> str | None:
    relative = failure_log_relative_path(execution_id, timestamp)
    path = uri_join(uri_parent(committer.delta_root), "logs", "failures", relative)
    return safe_text(path) if committer.fs.exists(path) else None


@dataclass(frozen=True)
class FailureSummary:
    rows: tuple[tuple[int, str, str], ...] = ()
    remainder: str = ""
    pointer: str = ""
    step_error: str = ""

    @property
    def single_example(self) -> str | None:
        if len(self.rows) == 1 and self.rows[0][0] == 1 and not self.remainder:
            _, cause, sample = self.rows[0]
            return f"{sample} · {cause}"
        return None


def group_failures(
    failures: Iterable[tuple[int, str, DeliveryIdentity | None]],
    failed_count: int,
    infrastructure_error: str | None,
    first: DeliveryIdentity | None,
) -> tuple[FailureSummary, tuple[str, DeliveryIdentity | None] | None]:
    """Count selected failed units and choose a diagnostic from the visible examples."""
    counts: Counter[tuple[str, str]] = Counter()
    samples: dict[tuple[str, str], tuple[int, str, DeliveryIdentity | None]] = {}
    missing = 0
    for index, error, delivery in failures:
        cause: FailureCause | None
        if delivery is None and infrastructure_error == error:
            cause = FailureCause(
                "", "No accepted result after infrastructure failure", None
            )
        else:
            cause = failure_cause(error)
        if cause is None:
            missing += 1
            continue
        key = cause.context, cause.message
        counts[key] += 1
        if key not in samples or index < samples[key][0]:
            samples[key] = (
                index,
                truncate_display_text(cause.example or f"unit {index}", 120),
                delivery,
            )
    if counts.total() + missing != failed_count:
        return FailureSummary(remainder="Failure breakdown unavailable"), None
    keys = nsmallest(3, counts, key=lambda key: (-counts[key], key))
    rows = tuple(
        (counts[key], truncate_display_text("".join(key), 240), samples[key][1])
        for key in keys
    )
    other = len(counts) - len(keys)
    remainder = []
    if other:
        balance = counts.total() - sum(counts[key] for key in keys)
        remainder.append(
            f"{balance:,} additional failed units across {other:,} other causes"
        )
    if missing:
        unit_label = "unit" if missing == 1 else "units"
        remainder.append(f"{missing:,} failed {unit_label} without cause details")
    sample = next(
        (samples[k] for k in keys if first is not None and samples[k][2] == first),
        next((samples[k] for k in keys if samples[k][2] is not None), None),
    )
    infra = failure_cause(infrastructure_error or "")
    return FailureSummary(
        rows, " · ".join(remainder), step_error=infra.label() if infra else ""
    ), (sample[1:] if sample else None)


def summarize_failures(
    step_run_id: str,
    run_id: str,
    failed_count: int,
    infrastructure_error: str | None,
    first: DeliveryIdentity | None,
    committer: RetainedCommitter,
    *,
    failed_deliveries: Mapping[int, DeliveryIdentity] | None = None,
) -> FailureSummary:
    """Group failed units for one step attempt from orchestration/units."""
    rows = (
        committer.scan_table(TablePath.UNITS)
        .filter(
            (pl.col("step_run_id") == step_run_id)
            & pl.col("status").is_in(["failed", "cancelled"])
            & pl.col("error").is_not_null()
        )
        .sort("unit_index")
        .select("unit_index", "error")
        .collect()
    )
    deliveries = failed_deliveries or {}
    summary, sample = group_failures(
        (
            (int(unit_index), str(error), deliveries.get(int(unit_index)))
            for unit_index, error in rows.iter_rows()
        ),
        failed_count,
        infrastructure_error,
        first,
    )
    pointer = f"Run {safe_text(run_id)} · step attempt {step_run_id}"
    if sample is not None and (delivery := sample[1]) is not None:
        example = sample[0]
        pointer += f" · delivery {delivery.delivery_id}"
        with suppress(Exception):
            path = example_log(delivery, committer)
            if path:
                label = (
                    "First failure log"
                    if delivery == first
                    else f"Example failure log ({example})"
                )
                pointer = f"{label}: {path}"
    return replace(summary, pointer=pointer)
