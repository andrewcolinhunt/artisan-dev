"""A curator's unit reads the files of its inputs, and only those can be reused."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from enum import StrEnum
from pathlib import Path
from typing import ClassVar, cast

import polars as pl
import pytest
from fixtures.pipeline_store import pipeline_store
from fixtures.retained_pipeline import NativePipelineRunner
from fsspec import AbstractFileSystem
from pydantic import BaseModel

from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.curator import ConsolidateAppendables, IngestCSV
from artisan.operations.examples import AppendableGenerator
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.schemas import ExecuteInput, InputSpec, OutputSpec, PostprocessInput
from artisan.schemas.artifact.appendable import AppendableArtifact
from artisan.schemas.artifact.csv import CSVArtifact
from artisan.schemas.artifact.file_ref import FileRefArtifact
from artisan.schemas.execution.artifact_result import ArtifactResult
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.utils.hashing import compute_content_digest

_READ: dict[str, Callable[[AbstractFileSystem, str], object]] = {}
_WRITE: dict[str, Callable[[ArtifactStore], None]] = {}


class _WriteFile(OperationDefinition):
    """Write one file."""

    name = "write_file"

    class OutputRole(StrEnum):
        file = "file"

    class Params(BaseModel):
        """Content of the file.

        Attributes:
            content: What the file holds.
        """

        content: str

    outputs: ClassVar = {
        "file": OutputSpec(artifact_type="file_ref", derives_from={"inputs": []})
    }
    params: Params

    def execute_function(self, inputs: ExecuteInput) -> None:
        """Leave the work to ``postprocess``."""

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        """Write the file where the framework keeps an operation's files."""
        assert inputs.files_dir is not None
        path = Path(inputs.files_dir) / "lines.txt"
        content = self.params.content.encode()
        path.write_bytes(content)
        file = FileRefArtifact.draft(
            str(path), compute_content_digest(content), len(content), inputs.step_number
        )
        result = ArtifactResult()
        result.add_artifact("file", file, sources={})
        return result


class _SplitLines(OperationDefinition):
    """Make one artifact of every line of a file, read in the way of the test."""

    name = "split_lines"

    class InputRole(StrEnum):
        file = "file"

    class OutputRole(StrEnum):
        line = "line"

    inputs: ClassVar = {"file": InputSpec(artifact_type="file_ref")}
    outputs: ClassVar = {
        "line": OutputSpec(artifact_type="csv", derives_from={"inputs": ["file"]})
    }
    hydrate_inputs: ClassVar[bool] = False

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> ArtifactResult:
        result = ArtifactResult(metadata={"split": True})
        files = artifact_store.get_artifacts_by_type(
            inputs["file"]["artifact_id"].to_list(), "file_ref"
        )
        for artifact_id, file in files.items():
            assert isinstance(file, FileRefArtifact)
            assert file.path is not None
            read = _READ["now"](artifact_store.filesystem, file.path)
            assert isinstance(read, bytes)
            for index, line in enumerate(read.splitlines()):
                result.add_artifact(
                    "line",
                    CSVArtifact.draft(line, f"{index}.csv", step_number),
                    sources={"file": [artifact_id]},
                )
        if not result.artifacts:
            return ArtifactResult(success=False, error="the file has no lines")
        return result


@pytest.fixture
def pipeline(tmp_path: Path) -> Iterator[PipelineManager]:
    with _open(tmp_path) as opened:
        yield opened


def _open(root: Path) -> PipelineManager:
    pipeline = PipelineManager.create(
        "curator-files",
        str(root / "store"),
        str(root / "staging"),
        working_root=str(root / "work"),
    )
    pipeline.runner = NativePipelineRunner(pipeline_store(pipeline))
    return pipeline


def _read(fs: AbstractFileSystem, path: str) -> bytes:
    with fs.open(path) as stream:
        return stream.read()


def _split(
    monkeypatch: pytest.MonkeyPatch,
    pipeline: PipelineManager,
    read: Callable[[AbstractFileSystem, str], object] = _read,
    content: str = "one\ntwo\ntwo\n",
) -> StepResult:
    monkeypatch.setitem(_READ, "now", read)
    files = pipeline.run(_WriteFile, params={"content": content})
    return pipeline.run(_SplitLines, inputs={"file": files.output("file")})


def _leave_open(fs: AbstractFileSystem, path: str) -> bytes:
    return fs.open(path).read()


def _read_text(fs: AbstractFileSystem, path: str) -> bytes:
    with fs.open(Path(path).as_uri(), "r", encoding="utf-8") as stream:
        assert stream.name == path
        return stream.read().encode()


def _look_first(fs: AbstractFileSystem, path: str) -> bytes:
    assert fs.exists(path)
    return _read(fs, path)


def _read_neighbour(fs: AbstractFileSystem, path: str) -> bytes:
    other = Path(path).with_name("neighbour")
    other.write_bytes(b"other\n")
    return _read(fs, str(other))


def _cat(fs: AbstractFileSystem, path: str) -> object:
    assert isinstance(fs, AbstractFileSystem)
    return fs.cat_file(path)


@pytest.mark.parametrize(
    ("read", "reused"),
    [
        (_read, True),
        (_leave_open, True),
        (_read_text, True),
        (_look_first, False),
        (_read_neighbour, False),
        (_cat, False),
    ],
)
def test_reading_only_the_files_of_the_inputs_can_be_reused(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    read: Callable[[AbstractFileSystem, str], object],
    reused: bool,
) -> None:
    dispositions = []
    for _ in range(2):
        with _open(tmp_path) as pipeline:
            step = _split(monkeypatch, pipeline, read)
            assert step.status is StepStatus.SUCCEEDED, step.error
            dispositions.append(step.disposition)
    assert dispositions == [
        StepDisposition.EXECUTED,
        StepDisposition.CACHE_HIT if reused else StepDisposition.EXECUTED,
    ]


def test_a_complete_result_keeps_its_order_repeats_and_parents(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    step = _split(monkeypatch, pipeline)
    assert step.status is StepStatus.SUCCEEDED, step.error
    assert step.metadata["split"] is True
    (lines,) = read_current_step_outputs(pipeline_store(pipeline), step.step_run_id)
    assert [item.artifact.content for item in lines.occurrences] == [
        b"one",
        b"two",
        b"two",
    ]
    store = ArtifactStore(pipeline.config.delta_root)
    (file,) = store.provenance.load_artifact_ids_by_type("file_ref")
    assert set(store.provenance.get_descendant_ids(file)) == {
        item.artifact.artifact_id for item in lines.occurrences
    }


def test_a_failed_result_fails_the_step(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    step = _split(monkeypatch, pipeline, content="")
    assert step.status is StepStatus.FAILED
    assert "the file has no lines" in (step.error or "")


def _change(path: str) -> None:
    Path(path).write_bytes(b"changed\n")


def _remove(path: str) -> None:
    Path(path).unlink()


_DAMAGE = {_change: "failed integrity", _remove: "No such file"}


@pytest.mark.parametrize("damage", _DAMAGE)
@pytest.mark.parametrize("when", ["before", "open", "ignored"])
def test_a_file_that_is_not_as_recorded_fails_the_step(
    pipeline: PipelineManager,
    monkeypatch: pytest.MonkeyPatch,
    damage: Callable[[str], None],
    when: str,
) -> None:
    def read(fs: AbstractFileSystem, path: str) -> bytes:
        if when == "open":
            with fs.open(path) as stream:
                damage(path)
                return stream.read()
        damage(path)
        try:
            return _read(fs, path)
        except Exception:
            if when == "ignored":
                return b"nothing\n"
            raise

    step = _split(monkeypatch, pipeline, read)
    assert step.status is StepStatus.FAILED
    assert _DAMAGE[damage] in (step.error or "")
    store = ArtifactStore(pipeline.config.delta_root)
    assert not store.provenance.load_artifact_ids_by_type("csv")


def _ingest(root: Path, source: Path) -> StepResult:
    with _open(root) as pipeline:
        return pipeline.run(IngestCSV, inputs=[str(source)])


def test_an_ingested_file_is_registered_again_before_a_reuse(tmp_path: Path) -> None:
    source = tmp_path / "source.csv"
    source.write_bytes(b"value\n1\n")
    assert _ingest(tmp_path, source).disposition is StepDisposition.EXECUTED
    assert _ingest(tmp_path, source).disposition is StepDisposition.CACHE_HIT
    source.write_bytes(b"value\n2\n")
    assert _ingest(tmp_path, source).disposition is StepDisposition.EXECUTED
    source.unlink()
    assert _ingest(tmp_path, source).status is StepStatus.FAILED


def test_a_damaged_stored_file_is_found_before_a_reuse(tmp_path: Path) -> None:
    source = tmp_path / "source.csv"
    source.write_bytes(b"value\n1\n")
    assert _ingest(tmp_path, source).disposition is StepDisposition.EXECUTED
    (stored,) = (tmp_path / "files").rglob("*.bin")
    stored.unlink()
    assert _ingest(tmp_path, source).disposition is StepDisposition.CACHE_HIT
    assert stored.read_bytes() == source.read_bytes()
    _change(str(stored))
    assert _ingest(tmp_path, source).status is StepStatus.FAILED


class _IngestLater(IngestCSV):
    """Read the file after something else changed it."""

    name = "ingest_later"

    def convert_file(
        self,
        file_ref: FileRefArtifact,
        step_number: int,
        *,
        fs: AbstractFileSystem | None = None,
    ) -> CSVArtifact:
        """Damage the stored file while it is being read."""
        assert file_ref.path is not None
        _READ["now"](cast("AbstractFileSystem", fs), file_ref.path)
        return super().convert_file(file_ref, step_number, fs=fs)


@pytest.mark.parametrize("damage", _DAMAGE)
def test_an_ingest_fails_if_a_file_changes_while_it_runs(
    pipeline: PipelineManager,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    damage: Callable[[str], None],
) -> None:
    source = tmp_path / "source.csv"
    source.write_bytes(b"value\n1\n")
    monkeypatch.setitem(_READ, "now", lambda fs, path: damage(path))
    step = pipeline.run(_IngestLater, inputs=[str(source)])
    assert step.status is StepStatus.FAILED
    assert _DAMAGE[damage] in (step.error or "")


class _OpenDirectly(IngestCSV):
    """Read the file without the filesystem that it is given."""

    name = "open_directly"

    def convert_file(
        self,
        file_ref: FileRefArtifact,
        step_number: int,
        *,
        fs: AbstractFileSystem | None = None,
    ) -> CSVArtifact:
        """Read the stored file with plain Python."""
        assert file_ref.path is not None
        assert file_ref.origin_step_number is None
        return CSVArtifact.draft(Path(file_ref.path).read_bytes(), "a.csv", step_number)


def test_an_ingest_that_bypasses_its_filesystem_is_not_reused(tmp_path: Path) -> None:
    source = tmp_path / "source.csv"
    source.write_bytes(b"value\n1\n")
    for _ in range(2):
        with _open(tmp_path) as pipeline:
            step = pipeline.run(_OpenDirectly, inputs=[str(source)])
            assert step.disposition is StepDisposition.EXECUTED, step.error


def _consolidate(
    root: Path, seed: int, *, skip_cache: bool = False
) -> tuple[StepResult, dict[str, str]]:
    """Return the step, and where the store now finds each of its records."""
    with _open(root) as pipeline:
        records = pipeline.run(
            AppendableGenerator, params={"count": 4, "num_files": 2, "seed": seed}
        )
        step = pipeline.run(
            ConsolidateAppendables,
            inputs={"records": records.output("records")},
            skip_cache=skip_cache,
        )
        assert step.status is StepStatus.SUCCEEDED, step.error
        (role,) = read_current_step_outputs(pipeline_store(pipeline), step.step_run_id)
        found = {}
        for item in role.occurrences:
            assert isinstance(item.artifact, AppendableArtifact)
            item.artifact.verify_external_content()
            assert item.artifact.artifact_id is not None
            found[item.artifact.artifact_id] = str(item.artifact.external_path)
        return step, found


def test_two_runs_that_write_a_file_do_not_share_it(tmp_path: Path) -> None:
    first, records = _consolidate(tmp_path, 1)
    (path,) = set(records.values())
    content = Path(path).read_bytes()
    assert len(content.splitlines()) == len(records) == 4

    second, others = _consolidate(tmp_path, 2)
    assert first.disposition is second.disposition is StepDisposition.EXECUTED
    assert not records.keys() & others.keys()
    assert set(others.values()) != {path}
    assert Path(path).read_bytes() == content

    run_again, rewritten = _consolidate(tmp_path, 1, skip_cache=True)
    assert run_again.disposition is StepDisposition.EXECUTED
    assert rewritten.keys() == records.keys()
    (rewritten_path,) = set(rewritten.values())
    assert len(Path(rewritten_path).read_bytes().splitlines()) == 4

    again, repeated = _consolidate(tmp_path, 1)
    assert again.disposition is StepDisposition.CACHE_HIT
    assert repeated.keys() == records.keys()


class _WriteFiles(OperationDefinition):
    """Use the files directory of the unit in the way of the test."""

    name = "write_files"

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> ArtifactResult:
        _WRITE["now"](artifact_store)
        return ArtifactResult(metadata={"files_root": artifact_store.files_root})


def _write(store: ArtifactStore) -> None:
    fs, root = store.filesystem, store.files_root
    assert root is not None
    assert fs.ls(root) == []
    fs.makedirs(f"{root}/{0}", exist_ok=True)
    with fs.open(f"{root}/0/part", "wb") as stream:
        stream.write(b"one")
    fs.mv(f"{root}/0/part", f"{root}/whole")
    assert fs.cat_file(f"{root}/whole") == b"one"


def _escape(store: ArtifactStore) -> None:
    store.filesystem.exists(f"{store.files_root}/../elsewhere")


def _copy_out(store: ArtifactStore) -> None:
    fs, root = store.filesystem, store.files_root
    fs.pipe_file(f"{root}/file", b"one")
    fs.copy(f"{root}/file", f"{root}.copy")


@pytest.mark.parametrize(
    ("write", "reused"), [(_write, True), (_escape, False), (_copy_out, False)]
)
def test_a_unit_has_a_files_directory_of_its_own(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    write: Callable[[ArtifactStore], None],
    reused: bool,
) -> None:
    monkeypatch.setitem(_WRITE, "now", write)
    steps = []
    for _ in range(2):
        with _open(tmp_path) as pipeline:
            steps.append(pipeline.run(_WriteFiles))
            assert steps[-1].status is StepStatus.SUCCEEDED, steps[-1].error
    root = Path(steps[0].metadata["files_root"])
    assert not root.exists()
    assert not root.is_relative_to(tmp_path / "files")
    assert not [item for item in (tmp_path / "files").rglob("*") if item.is_file()]
    expected = StepDisposition.CACHE_HIT if reused else StepDisposition.EXECUTED
    assert steps[1].disposition is expected
    if not reused:
        assert steps[1].metadata["files_root"] != str(root)


def test_a_failed_curator_leaves_no_file_in_the_store(
    pipeline: PipelineManager, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def write(store: ArtifactStore) -> None:
        _write(store)
        msg = "stopped after writing"
        raise RuntimeError(msg)

    monkeypatch.setitem(_WRITE, "now", write)
    step = pipeline.run(_WriteFiles)
    assert step.status is StepStatus.FAILED
    assert "stopped after writing" in (step.error or "")
    assert not [item for item in (tmp_path / "files").rglob("*") if item.is_file()]


class _CopyWholeFiles(OperationDefinition):
    """Join the files of all records, then read the new file back to check it."""

    name = "copy_whole_files"

    class InputRole(StrEnum):
        records = "records"

    class OutputRole(StrEnum):
        records = "records"

    inputs: ClassVar = {"records": InputSpec(artifact_type="appendable")}
    outputs: ClassVar = {
        "records": OutputSpec(
            artifact_type="appendable", derives_from={"inputs": ["records"]}
        )
    }
    hydrate_inputs: ClassVar[bool] = False

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> ArtifactResult:
        fs = artifact_store.filesystem
        directory = f"{artifact_store.files_root}/{step_number}"
        fs.makedirs(directory, exist_ok=True)
        records = artifact_store.get_artifacts_by_type(
            inputs["records"]["artifact_id"].to_list(), "appendable"
        )
        with fs.open(f"{directory}/combined.jsonl", "wb") as combined:
            for path in sorted({str(item.external_path) for item in records.values()}):
                with fs.open(path, "rb") as source:
                    combined.write(source.read())
        with fs.open(f"{directory}/combined.jsonl", "rb") as combined:
            assert len(combined.read().splitlines()) == len(records)
        result = ArtifactResult()
        for artifact_id, record in records.items():
            assert isinstance(record, AppendableArtifact)
            record.verify_external_content(fs=fs)
            draft = record.model_copy(
                update={
                    "artifact_id": None,
                    "origin_step_number": step_number,
                    "external_path": f"{directory}/combined.jsonl",
                }
            )
            draft.verify_external_content(fs=fs)
            result.add_artifact("records", draft, sources={"records": [artifact_id]})
        return result


def test_a_curator_can_check_the_file_that_it_wrote(tmp_path: Path) -> None:
    for disposition in (StepDisposition.EXECUTED, StepDisposition.CACHE_HIT):
        with _open(tmp_path) as pipeline:
            made = pipeline.run(
                AppendableGenerator, params={"count": 4, "num_files": 2}
            )
            step = pipeline.run(
                _CopyWholeFiles, inputs={"records": made.output("records")}
            )
            assert step.disposition is disposition, step.error
            (role,) = read_current_step_outputs(
                pipeline_store(pipeline), step.step_run_id
            )
            for item in role.occurrences:
                item.artifact.verify_external_content()
            paths = {item.artifact.external_path for item in role.occurrences}
            assert len(paths) == 1
            assert len(role.occurrences) == 4


class _SplitIfGiven(_SplitLines):
    """Make nothing when no file is given."""

    name = "split_if_given"

    class OutputRole(StrEnum):
        line = "line"

    inputs: ClassVar = {"file": InputSpec(artifact_type="file_ref", required=False)}
    outputs: ClassVar = {
        "line": OutputSpec(
            artifact_type="csv", derives_from={"inputs": ["file"]}, required=False
        )
    }

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> ArtifactResult:
        if "file" in inputs:
            return super().execute_curator(inputs, step_number, artifact_store)
        return ArtifactResult(artifacts={"line": []}, lineage={"line": []})


def test_an_ingest_can_run_without_a_file(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(_READ, "now", _read)
    file = pipeline.run(_WriteFile, params={"content": "a\nb"}).output("file")
    for inputs, counts in ((None, []), ({"file": file}, [2])):
        step = pipeline.run(_SplitIfGiven, inputs=inputs)
        assert step.status is StepStatus.SUCCEEDED, step.error
        roles = read_current_step_outputs(pipeline_store(pipeline), step.step_run_id)
        assert [len(role.occurrences) for role in roles if role.occurrences] == counts
