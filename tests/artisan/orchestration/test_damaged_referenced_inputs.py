"""A step that refers to stored inputs is refused if their content was damaged."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar

import pytest
from deltalake import DeltaTable
from fixtures.pipeline_store import pipeline_store
from fixtures.retained_pipeline import NativePipelineRunner
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.curator import Merge
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.engine.retained_step_results import RetainedStepResults
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.schemas import ArtifactResult, CSVArtifact, FileRefArtifact, OutputSpec
from artisan.schemas.orchestration.output_reference import OutputReference
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.specs.input_models import ExecuteInput, PostprocessInput
from artisan.storage.io.admission import read_admission_record
from artisan.storage.io.repair import repair_store
from artisan.storage.io.repair_report import RepairReport
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_plan import RetainedCommitPlan
from artisan.utils.hashing import compute_content_digest

_DAMAGE = ("row_changed", "row_deleted", "file_replaced", "file_deleted")
_OCCURRENCES = "provenance/retained_occurrences"
_FILE = b"stored in a file"


class _Interrupted(BaseException):
    """Stop the controller where a killed process would stop."""


class _Source(OperationDefinition):
    """Make one artifact with its content in a row and one with it in a file."""

    name = "damaged_input_source"

    class OutputRole(StrEnum):
        csv = "csv"
        file = "file"

    outputs: ClassVar = {
        "csv": OutputSpec(artifact_type="csv", derives_from={"inputs": []}),
        "file": OutputSpec(artifact_type="file_ref", derives_from={"inputs": []}),
    }

    def execute_function(self, inputs: ExecuteInput) -> None:
        """Leave the work to postprocessing."""

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        assert inputs.files_dir is not None
        path = Path(inputs.files_dir) / "source.bin"
        path.write_bytes(_FILE)
        result = ArtifactResult()
        result.add_artifact(
            "csv", CSVArtifact.draft(b"value\n1\n", "source.csv"), sources={}
        )
        result.add_artifact(
            "file",
            FileRefArtifact.draft(
                path=str(path),
                content_hash=compute_content_digest(_FILE),
                size_bytes=len(_FILE),
                original_name="source",
                extension=".bin",
            ),
            sources={},
        )
        return result


def _open(root: Path) -> PipelineManager:
    pipeline = PipelineManager.create(
        "damaged-inputs",
        str(root / "store"),
        str(root / "staging"),
        files_root=str(root / "files"),
        working_root=str(root / "work"),
    )
    pipeline.runner = NativePipelineRunner(pipeline_store(pipeline))
    return pipeline


def _source(pipeline: PipelineManager) -> list[OutputReference]:
    source = pipeline.run(_Source)
    assert source.status == StepStatus.SUCCEEDED, source.error
    return [source.output("csv"), source.output("file")]


def _damage(root: Path, change: str) -> None:
    if change == "output_unrecorded":
        DeltaTable(str(root / "store" / _OCCURRENCES)).delete()
        return
    if change.startswith("row"):
        table = DeltaTable(str(root / "store/artifacts/csvs"))
        if change == "row_changed":
            table.update(updates={"content": "X'76616C75650A320A'"})
        else:
            table.delete()
        return
    (stored,) = [path for path in (root / "files").rglob("*") if path.is_file()]
    if change == "file_replaced":
        stored.write_bytes(bytes(len(_FILE)))
    else:
        stored.unlink()


def _assert_refused(step: StepResult) -> None:
    assert step.status == StepStatus.FAILED
    assert step.disposition is None
    assert step.error


@pytest.mark.parametrize("change", [*_DAMAGE, "output_unrecorded"])
@pytest.mark.parametrize("moment", ["before_step", "before_commit"])
def test_merge_of_damaged_input_is_not_accepted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: str, moment: str
) -> None:
    accept = RetainedCommitter.accept_group

    def damage_then_accept(self: RetainedCommitter, *args: Any, **options: Any) -> Any:
        _damage(tmp_path, change)
        return accept(self, *args, **options)

    with _open(tmp_path) as pipeline:
        inputs = _source(pipeline)
        with monkeypatch.context() as patched:
            if moment == "before_step":
                _damage(tmp_path, change)
            else:
                patched.setattr(RetainedCommitter, "accept_group", damage_then_accept)
            _assert_refused(pipeline.run(Merge, inputs=inputs))
        _assert_refused(pipeline.run(Merge, inputs=inputs))


@pytest.mark.parametrize("change", _DAMAGE)
@pytest.mark.parametrize("scope", ["step", "unit"])
def test_merge_result_is_not_reused_after_its_input_is_damaged(
    tmp_path: Path, change: str, scope: str
) -> None:
    with _open(tmp_path) as pipeline:
        inputs = _source(pipeline)
        for expected in (StepDisposition.EXECUTED, StepDisposition.CACHE_HIT):
            assert pipeline.run(Merge, inputs=inputs).disposition == expected
        if scope == "unit":
            _damage(tmp_path, change)
            _assert_refused(pipeline.run(Merge, inputs=inputs))
            return
    with _open(tmp_path) as rerun:
        inputs = _source(rerun)
        _damage(tmp_path, change)
        _assert_refused(rerun.run(Merge, inputs=inputs))


@contextmanager
def _interrupted_at(monkeypatch: pytest.MonkeyPatch, location: str) -> Iterator[None]:
    def stop(reached: str) -> None:
        if reached == location:
            raise _Interrupted

    with monkeypatch.context() as patched:
        patched.setattr(
            RetainedCommitter,
            "_checkpoint",
            staticmethod(lambda reached, *_args: stop(reached)),
        )
        patched.setattr(
            RetainedStepResults,
            "_checkpoint",
            lambda _self, reached: stop(f"step_{reached}"),
        )
        yield


def _repair(root: Path) -> RepairReport:
    return repair_store(
        delta_root=str(root / "store"),
        staging_root=str(root / "staging"),
        files_root=str(root / "files"),
        fs=LocalFileSystem(),
        apply=True,
    )


@pytest.mark.parametrize("change", _DAMAGE)
@pytest.mark.parametrize(
    ("location", "reused"),
    [("claimed", False), ("planned", False), ("step_plan", False), ("step_plan", True)],
)
def test_interrupted_merge_is_not_completed_after_its_input_is_damaged(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
    location: str,
    reused: bool,
) -> None:
    with _open(tmp_path) as pipeline:
        outputs = read_current_step_outputs(
            pipeline_store(pipeline), _source(pipeline)[0].source.step_run_id
        )
        ids = {
            group.role: [item.artifact.artifact_id for item in group.occurrences]
            for group in outputs
        }
    if reused:
        with _open(tmp_path) as pipeline:
            merged = pipeline.run(Merge, inputs=ids)
            assert merged.status == StepStatus.SUCCEEDED, merged.error
    with (
        pytest.raises(BaseExceptionGroup, match="cleanup failed"),
        _open(tmp_path) as pipeline,
        _interrupted_at(monkeypatch, location),
    ):
        run_id = pipeline.config.pipeline_run_id
        pipeline.run(Merge, inputs=ids)
    _damage(tmp_path, change)

    with pytest.raises((StoreIntegrityError, FileNotFoundError)):
        PipelineManager.resume(
            str(tmp_path / "store"),
            str(tmp_path / "staging"),
            pipeline_run_id=run_id,
            files_root=str(tmp_path / "files"),
        )
    found = {item.classification for item in _repair(tmp_path).items}
    assert {"corrupt", "incomplete"} <= found


def test_inputs_must_match_what_their_producers_recorded(tmp_path: Path) -> None:
    with _open(tmp_path) as pipeline:
        merged = pipeline.run(Merge, inputs=_source(pipeline))
        committer = pipeline_store(pipeline)
        with committer._read_snapshot() as read:
            (plan,) = [
                plan
                for plan in read.control_plans()
                if isinstance(plan, RetainedCommitPlan)
                and plan.step_run_id == merged.step_run_id
            ]
            boundary = read_admission_record(
                plan.admission, delta_root=committer.delta_root, fs=committer.fs
            ).boundary
            read.require_stored(boundary)
            first, second = boundary.input_attribution
            swapped = boundary.model_copy(
                update={
                    "input_attribution": (
                        first.model_copy(update={"producer": second.producer}),
                        second.model_copy(update={"producer": first.producer}),
                    )
                }
            )
            with pytest.raises(StoreIntegrityError, match="accepted producer output"):
                read.require_stored(swapped)
