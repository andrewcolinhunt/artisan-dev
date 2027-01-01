"""Operator output stays bounded and preserves the published step outcome."""

from __future__ import annotations

import logging
from io import StringIO
from pathlib import Path

import pytest
from fixtures.composition_operations import Transform, structure
from fixtures.retained_pipeline import NativePipelineRunner
from rich.console import Console

from artisan.execution.exceptions import WORKER_OUTPUT_HEADING
from artisan.orchestration import PipelineManager
from artisan.orchestration._display_failures import (
    failure_cause,
    group_failures,
)
from artisan.orchestration._run_output import RunOutput, StepRow
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.specs.input_models import PreprocessInput
from artisan.utils.configuration_secrets import safe_text


class MissingColumn(Transform):
    name = "score"

    def preprocess(self, inputs: PreprocessInput) -> dict[str, object]:
        msg = 'sample.csv, row 18: missing column "score"'
        raise ValueError(msg)


def test_group_failures_10000_controller_messages() -> None:
    causes = ["missing column"] * 9821 + ["invalid number"] * 164 + ["empty file"] * 15
    messages = (
        (
            index,
            f'Call root [execute]: Traceback (most recent call last):\n  File "op.py", line {index}\nValueError: sample_{index}.csv, row {index}: {cause}',
            None,
        )
        for index, cause in enumerate(causes)
    )
    summary, _ = group_failures(messages, 10000, None, None)
    assert [(count, sample) for count, _, sample in summary.rows] == [
        (9821, "sample_0.csv"),
        (164, "sample_9821.csv"),
        (15, "sample_9985.csv"),
    ]
    assert not summary.remainder


def test_group_failures_unique_and_missing_evidence_reconcile() -> None:
    errors = [(i, f"code {i:05d}", None) for i in range(9999)]
    errors.append((9999, "[truncated]\nValueError: incomplete", None))
    summary, _ = group_failures(errors, 10000, None, None)
    assert [row[1] for row in summary.rows] == [
        "code 00000",
        "code 00001",
        "code 00002",
    ]
    assert (
        summary.remainder
        == "9,996 additional failed units across 9,996 other causes · 1 failed unit without cause details"
    )


def test_failure_display_sanitizes_untrusted_labels() -> None:
    assert safe_text("\x1b[31mred\x1b[0m") == "red"
    assert safe_text("s3://user:key@bucket/log?token=value") == "s3://bucket/log"
    assert (
        failure_cause("Traceback (most recent call last):\nValueError: line\ncontinued")
        is None
    )
    first = failure_cause('ValueError: a.csv, row 1: missing column "x"')
    second = failure_cause('ValueError: b.csv, row 1: missing column "y"')
    assert first
    assert second
    assert first.message != second.message
    crashed = failure_cause(
        f"Unit 3: worker killed by SIGSEGV\n{WORKER_OUTPUT_HEADING}\nOSError: noise"
    )
    assert crashed
    assert crashed.message == "Unit 3: worker killed by SIGSEGV"


def test_overlapping_runs_keep_distinct_plain_rows() -> None:
    stream = StringIO()
    console = Console(file=stream, force_terminal=True, width=80)
    first = RunOutput("example", "run-one", console)
    second = RunOutput("example", "run-two", console)
    first.open()
    first.start(lambda: StepRow(0, "a", "running"))
    second.open()
    try:
        second.start(lambda: StepRow(0, "b", "running"))
        first.settled(StepRow(0, "a", "succeeded"))
        second.settled(StepRow(0, "b", "succeeded"))
    finally:
        first.close()
        second.close()
    assert "[run-one] Step 0  a  succeeded" in stream.getvalue()
    assert "[run-two] Step 0  b  succeeded" in stream.getvalue()


def test_public_run_display_shows_selected_failure_and_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    logger = logging.getLogger("artisan")
    monkeypatch.setattr(logger, "handlers", [])
    monkeypatch.setattr(logger, "propagate", False)
    monkeypatch.setattr(logger, "level", logging.NOTSET)
    with PipelineManager.create(
        "measure", str(tmp_path / "delta"), str(tmp_path / "stage")
    ) as pipeline:
        runner = NativePipelineRunner()
        inputs = {"structure": [structure(0)]}
        pipeline.run(Transform, inputs=inputs, step_runner=runner)
        cached = pipeline.submit(Transform, inputs=inputs, step_runner=runner).result()
        failed = pipeline.run(MissingColumn, inputs=inputs, step_runner=runner)
    assert cached.disposition == StepDisposition.CACHE_HIT
    assert failed.status == StepStatus.FAILED
    console = capsys.readouterr()
    assert console.out == ""
    assert "reused from cache" in console.err
    assert console.err.count("First failure observed:") == 1
    assert console.err.index("First failure observed:") < console.err.index(
        "Step 2  score  failed"
    )
    assert console.err.count("finished with errors") == 1
    assert "\r" not in console.err
    assert "Traceback" not in console.err
    assert f"step attempt {failed.step_run_id}" in console.err
    assert "missing column" in console.err
    assert pipeline.log_path
    saved = Path(pipeline.log_path).read_text()
    assert saved.count("Step 2  score  failed") == 1
    assert "preparing" not in saved
    pipeline.finalize()
    assert not capsys.readouterr().err


@pytest.mark.parametrize("first_index", [0, 1, 2, 4, None])
def test_diagnostic_uses_only_visible_selected_examples(
    first_index: int | None,
) -> None:
    from artisan.schemas.execution.assignment import (
        AssignmentAttempt,
        AssignmentIdentity,
        DeliveryIdentity,
    )

    deliveries = [
        DeliveryIdentity.new(
            AssignmentAttempt(
                assignment=AssignmentIdentity(step_run_id="a" * 32, unit_index=i),
                attempt=0,
                generation=0,
                recipe_digest="b" * 32,
                input_context_digest="c" * 32,
                software_digest="d" * 64,
            )
        )
        for i in range(5)
    ]
    first = deliveries[first_index] if first_index is not None else None
    messages = list(zip(range(5), ["A", "A", "B", "C", "D"], deliveries, strict=True))
    summary, selected = group_failures(reversed(messages), 5, None, first)
    assert summary.rows[0] == (2, "A", "unit 0")
    expected = 2 if first_index == 2 else 0
    assert selected == (f"unit {expected}", deliveries[expected])


def test_broken_notebook_display_falls_back_to_static_output() -> None:
    class BrokenHandle:
        def update(self, bundle: dict[str, str], *, raw: bool) -> None:
            assert raw
            assert "&lt;example&gt;" in bundle["text/html"]
            msg = "closed publisher"
            raise OSError(msg)

    stream = StringIO()
    display = RunOutput("<example>", "run", Console(file=stream, force_jupyter=True))
    display._handle = BrokenHandle()
    row = StepRow(0, "score", "failed")
    display.start(lambda: row)
    display.settled(row)
    display.close("Finished with errors")
    assert "Pipeline  <example>" in stream.getvalue()
    assert "Finished with errors" in stream.getvalue()


def test_display_opt_out_keeps_session_summary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    logger = logging.getLogger("artisan")
    monkeypatch.setattr(logger, "handlers", [])
    monkeypatch.setattr(logger, "propagate", False)
    monkeypatch.setattr(logger, "level", logging.NOTSET)
    with PipelineManager.create(
        "silent", str(tmp_path / "delta"), str(tmp_path / "stage"), display=False
    ) as pipeline:
        pass
    captured = capsys.readouterr()
    assert (captured.out, captured.err) == ("", "")
    assert pipeline.log_path
    assert "finished with no steps" in Path(pipeline.log_path).read_text()


def test_long_failure_label_truncates_at_word_boundary_with_ellipsis() -> None:
    from artisan.orchestration._display_failures import truncate_display_text
    from artisan.schemas.operation_config.environment import Environment

    # Word-boundary truncation avoids chopping words in half and appends an ellipsis.
    sentence = "ValueError: " + " ".join(f"word{i}" for i in range(60))
    cause = failure_cause(sentence)
    assert cause is not None
    label = cause.label()
    assert len(label) <= 240
    assert label.endswith("…")
    assert not label[:-1].endswith(" ")
    # Verify the last word before the ellipsis is complete (matches an actual word in sentence).
    last_word = label[:-1].rsplit(" ", 1)[-1]
    assert last_word in sentence.split()

    # Long unbroken tokens still truncate cleanly within the limit with an ellipsis.
    unbroken = "x" * 200
    cut = truncate_display_text(unbroken, 120)
    assert len(cut) == 120
    assert cut.endswith("…")

    # Environment.from_pixi docstring describes PEP 517 packages accurately.
    doc = Environment.from_pixi.__doc__ or ""
    assert "standard PEP 517 Python packages" in doc
    assert "pure-Python static Hatch packages" not in doc
