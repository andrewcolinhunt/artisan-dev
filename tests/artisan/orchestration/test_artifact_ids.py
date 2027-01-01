"""Tests for PipelineManager.artifact_ids() helper."""

from __future__ import annotations

import threading
from pathlib import Path
from typing import Any

import pytest
from fixtures.composition_operations import Transform, structure
from fixtures.curator_steps import DynamicCurator
from fixtures.failure_ops import FailExecute
from fixtures.output_references import output_reference
from fixtures.pipeline_store import pipeline_store
from fixtures.retained_pipeline import NativePipelineRunner

from artisan.operations.examples import DataGenerator, DataTransformer
from artisan.orchestration import PipelineManager
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.enums import FailurePolicy
from artisan.schemas.orchestration.output_reference import OutputReference, StepSource
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage import ArtifactStore


class _LockedNativeRunner(NativePipelineRunner):
    """Serialize in-process unit execution across concurrent worker packs."""

    def __init__(self) -> None:
        super().__init__()
        self._lock = threading.Lock()

    def _invoke(self, assignment: Any, dispatch: Any) -> Any:
        with self._lock:
            return super()._invoke(assignment, dispatch)


def _pipeline(tmp_path: Path, name: str = "ids-test") -> PipelineManager:
    return PipelineManager.create(
        name,
        str(tmp_path / "delta"),
        str(tmp_path / "staging"),
        working_root=str(tmp_path / "work"),
        default_step_runner=_LockedNativeRunner(),
        display=False,
    )


def test_artifact_ids_accepts_all_target_forms_and_works_after_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _pipeline(tmp_path) as pipeline:
        gen = pipeline.run(DataGenerator, params={"count": 3, "seed": 7}, name="gen")
        tx = pipeline.run(
            DataTransformer,
            inputs={"dataset": gen.output("datasets")},
            name="transform",
        )
        # Repeat step_name at step 2 to verify highest-position default and disambiguation
        tx2 = pipeline.run(
            DataTransformer,
            inputs={"dataset": gen.output("datasets")},
            params={"scale_factor": 3.0},
            name="transform",
        )

        # Verify no payload hydration happens (block content table scans)
        monkeypatch.setattr(
            "artisan.storage.core.retained_reader.read_stored_content",
            lambda *args, **kwargs: pytest.fail("Payload hydration must not occur"),
        )

        expected_gen = pipeline.artifact_ids(gen.output("datasets"))
        assert len(expected_gen) == 3
        assert pipeline.artifact_ids(gen, "datasets") == expected_gen
        assert pipeline.artifact_ids("gen", "datasets") == expected_gen
        assert pipeline.artifact_ids(0, "datasets") == expected_gen

        # Repeated step_name resolves to highest step_number by default, disambiguates with step_number=
        ids_tx1 = pipeline.artifact_ids(tx.output("dataset"))
        ids_tx2 = pipeline.artifact_ids(tx2.output("dataset"))
        assert ids_tx1 != ids_tx2
        assert pipeline.artifact_ids("transform", "dataset") == ids_tx2
        assert pipeline.artifact_ids("transform", "dataset", step_number=1) == ids_tx1
        assert pipeline.artifact_ids(1, "dataset") == ids_tx1
        assert pipeline.artifact_ids(2, "dataset") == ids_tx2

        # Matches store membership exactly
        store = ArtifactStore(pipeline.config.delta_root)
        mem = store.provenance.load_accepted_membership_df(
            pipeline_run_id=pipeline.pipeline_run_id, step_numbers=[0]
        )
        assert set(expected_gen) == set(mem["artifact_id"].to_list())

    # Usable after finalize()/close()
    assert pipeline.artifact_ids(gen.output("datasets")) == expected_gen
    assert pipeline.artifact_ids("gen", "datasets") == expected_gen
    assert pipeline.artifact_ids(0, "datasets") == expected_gen


def test_artifact_ids_awaits_pending_future_ref_step_name_and_step_number(
    tmp_path: Path,
) -> None:
    runner = _LockedNativeRunner()
    runner.release.clear()
    with PipelineManager.create(
        "pending-ids",
        str(tmp_path / "delta"),
        str(tmp_path / "staging"),
        working_root=str(tmp_path / "work"),
        default_step_runner=runner,
        display=False,
    ) as pipeline:
        try:
            fut = pipeline.submit(
                Transform, inputs={"structure": [structure(0), structure(1)]}, name="t"
            )
            dyn = pipeline.submit(DynamicCurator, name="dyn")
            assert runner.entered.wait(5)
            assert not fut.done()
            assert not dyn.done()
            runner.release.set()

            # Awaiting via StepFuture, OutputReference, str (including dynamic curator!), and int
            ids_from_fut = pipeline.artifact_ids(fut, "structure")
            assert len(ids_from_fut) == 2
            assert pipeline.artifact_ids(fut.output("structure")) == ids_from_fut
            assert pipeline.artifact_ids("t", "structure") == ids_from_fut
            assert pipeline.artifact_ids(0, "structure") == ids_from_fut
            # Dynamic curator output role materializes on completion via step_name
            dyn_ids = pipeline.artifact_ids("dyn", "found")
            assert len(dyn_ids) == 1
        finally:
            runner.release.set()


def test_artifact_ids_handles_skipped_empty_succeeded_partial_failed_and_cancelled(
    tmp_path: Path,
) -> None:
    with _pipeline(tmp_path) as pipeline:
        # 1. SKIPPED non-dynamic step returns [] for declared role, raises ValueError for bogus role
        skipped = pipeline.run(Transform, inputs=[], name="empty_tx")
        assert skipped.status == StepStatus.SKIPPED
        assert pipeline.artifact_ids(skipped, "structure") == []
        assert pipeline.artifact_ids(skipped.output("structure")) == []
        assert pipeline.artifact_ids("empty_tx", "structure") == []
        with pytest.raises(ValueError, match="not available"):
            pipeline.artifact_ids(skipped, "bogus")
        bad_skipped_ref = OutputReference(
            source=StepSource(
                store=pipeline_store(pipeline).store_identity,
                step_run_id=skipped.step_run_id,
            ),
            role="bogus",
        )
        with pytest.raises(ValueError, match="not available"):
            pipeline.artifact_ids(bad_skipped_ref)

        # 2. SUCCEEDED step with zero accepted outputs for a declared role returns []
        from artisan.operations.curator import Filter
        from artisan.operations.examples import MetricCalculator

        gen = pipeline.run(DataGenerator, params={"count": 1, "seed": 2}, name="gen_f")
        pipeline.run(
            MetricCalculator, inputs={"dataset": gen.output("datasets")}, name="score_f"
        )
        filtered = pipeline.run(
            Filter,
            inputs={"passthrough": gen.output("datasets")},
            params={
                "criteria": [
                    {"metric": "distribution.min", "operator": "gt", "value": 1e9}
                ]
            },
            name="filter_empty",
        )
        assert filtered.status == StepStatus.SUCCEEDED
        assert pipeline.artifact_ids(filtered, "passthrough") == []
        assert pipeline.artifact_ids(filtered.output("passthrough")) == []

        empty_dyn = pipeline.run(DynamicCurator, params={"empty": True}, name="edyn")
        assert empty_dyn.status == StepStatus.SUCCEEDED
        with pytest.raises(ValueError, match="not available"):
            pipeline.artifact_ids(empty_dyn, "found")

        # 3. FAILED step raises ValueError
        failed = pipeline.run(FailExecute, name="boom")
        assert failed.status == StepStatus.FAILED
        with pytest.raises(ValueError, match="ended with status 'failed'"):
            pipeline.artifact_ids(failed, "data")
        with pytest.raises(ValueError, match="ended with status 'failed'"):
            pipeline.artifact_ids("boom", "data")
        with pytest.raises(ValueError, match="ended with status 'failed'"):
            pipeline.artifact_ids(failed.step_number, "data")
        failed_ref = OutputReference(
            source=StepSource(
                store=pipeline_store(pipeline).store_identity,
                step_run_id=failed.step_run_id,
            ),
            role="data",
        )
        with pytest.raises(ValueError, match="ended with status 'failed'"):
            pipeline.artifact_ids(failed_ref)

        # 4. PARTIAL step returns accepted artifact IDs
        src_bad = tmp_path / "bad.csv"
        src_good = tmp_path / "good.csv"
        src_bad.write_text("id,x\n0,not-a-number\n")
        src_good.write_text("id,x\n0,1.5\n")
        from artisan.operations.curator import IngestCSV

        ing = pipeline.run(IngestCSV, inputs=[src_bad, src_good])
        partial = pipeline.run(
            DataTransformer,
            inputs={"dataset": ing.output("csv")},
            failure_policy=FailurePolicy.CONTINUE,
            name="partial_tx",
        )
        assert partial.status == StepStatus.PARTIAL
        assert len(pipeline.artifact_ids(partial, "dataset")) == 1
        assert pipeline.artifact_ids(
            partial.output("dataset")
        ) == pipeline.artifact_ids("partial_tx", "dataset")

    # 5. CANCELLED step raises ValueError
    runner = _LockedNativeRunner()
    runner.release.clear()
    with PipelineManager.create(
        "cancel-ids",
        str(tmp_path / "cancel_delta"),
        str(tmp_path / "cancel_staging"),
        working_root=str(tmp_path / "cancel_work"),
        default_step_runner=runner,
        display=False,
    ) as cancel_pipe:
        try:
            first = cancel_pipe.submit(
                Transform, inputs={"structure": [structure(0)]}, name="first"
            )
            queued = cancel_pipe.submit(
                Transform, inputs={"structure": [structure(1)]}, name="queued"
            )
            assert runner.entered.wait(5)
            cancel_pipe.cancel()
        finally:
            runner.release.set()
        first.result()
        cancelled = queued.result()
        assert cancelled.status == StepStatus.CANCELLED
        with pytest.raises(ValueError, match="ended with status 'cancelled'"):
            cancel_pipe.artifact_ids(cancelled, "structure")
        with pytest.raises(ValueError, match="ended with status 'cancelled'"):
            cancel_pipe.artifact_ids("queued", "structure")
        cancelled_ref = OutputReference(
            source=StepSource(
                store=pipeline_store(cancel_pipe).store_identity,
                step_run_id=cancelled.step_run_id,
            ),
            role="structure",
        )
        with pytest.raises(ValueError, match="ended with status 'cancelled'"):
            cancel_pipe.artifact_ids(cancelled_ref)


def test_artifact_ids_validation_store_identity_unknown_and_nonterminal(
    tmp_path: Path,
) -> None:
    with _pipeline(tmp_path / "store_a", name="a") as pipe_a:
        gen_a = pipe_a.run(DataGenerator, params={"count": 1, "seed": 1})
        failed_a = pipe_a.run(FailExecute, name="failed_a")

    with _pipeline(tmp_path / "store_b", name="b") as pipe_b:
        # Cross-store OutputReference rejected
        with pytest.raises(ValueError, match="different store"):
            pipe_b.artifact_ids(gen_a.output("datasets"))

        # Cross-store StepResult checks store identity BEFORE failed status!
        with pytest.raises(ValueError, match="different store"):
            pipe_b.artifact_ids(failed_a, "data")

        # Unknown step attempt via OutputReference raises ValueError (not PersistenceIntegrityError)
        unknown_ref = output_reference(
            "e" * 32,
            role="datasets",
            store=pipeline_store(pipe_b).store_identity,
        )
        with pytest.raises(ValueError, match="Unknown step attempt"):
            pipe_b.artifact_ids(unknown_ref)

        # Foreign nonterminal attempt raises ValueError (not StoreIntegrityError)
        tracker = RetainedStepTracker(pipeline_store(pipe_b), "foreign-run")
        pending_id = "f" * 32
        tracker.create_attempt(
            StepStartRecord(
                step_run_id=pending_id,
                step_number=0,
                step_name="pending_foreign",
                operation_class="synthetic.Op",
                params_json="{}",
                input_refs_json="{}",
                compute_backend="local",
                compute_options_json="{}",
                output_roles_json='["data"]',
                output_types_json='{"data": "csv"}',
            )
        )
        pending_ref = output_reference(
            pending_id,
            role="data",
            store=pipeline_store(pipe_b).store_identity,
        )
        with pytest.raises(ValueError, match="not ready"):
            pipe_b.artifact_ids(pending_ref)

        # Type and argument validation
        with pytest.raises(TypeError):
            pipe_b.artifact_ids(True, "datasets")  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            pipe_b.artifact_ids(object(), "datasets")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="nonnegative"):
            pipe_b.artifact_ids(-1, "datasets")
        with pytest.raises(ValueError, match="cannot be combined"):
            pipe_b.artifact_ids(
                output_reference("e" * 32, store=pipeline_store(pipe_b).store_identity),
                "datasets",
            )
        with pytest.raises(ValueError, match="nonempty string"):
            pipe_b.artifact_ids("missing", "")
        with pytest.raises(ValueError, match="No current step named"):
            pipe_b.artifact_ids("missing", "datasets")
