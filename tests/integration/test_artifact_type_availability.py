"""A store outlives the set of artifact types that one process has registered."""

from __future__ import annotations

from pathlib import Path

import pytest
from fixtures.application_process import run_application_process

pytestmark = pytest.mark.integration

PRELUDE = """
import json, sys
from pathlib import Path
import polars as pl
import pytest
from artisan.errors import ApplicationRegistrationError
from artisan.operations.curator import Merge
from artisan.operations.examples import DataGenerator, MetricCalculator
from artisan.orchestration import PipelineManager, list_runs, run_status
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.io.retained_store import open_configured_store
from artisan.visualization import build_macro_graph, build_micro_graph, inspect_step
from integration.conftest import _SerialNativePipelineRunner, create_native_pipeline

root = Path(sys.argv[1])
delta = str(root / "delta")
note_table = root / "delta" / "artifacts" / "application_notes"
roots = dict(delta_root=delta, staging_root=str(root / "staging"))

def pipeline(name):
    return create_native_pipeline(name=name, working_root=str(root / "work"), **roots)

def resume(run):
    runner = _SerialNativePipelineRunner(open_configured_store(delta))
    with PipelineManager.resume(pipeline_run_id=run, default_step_runner=runner, **roots) as manager:
        return manager.get_step(0).status

def ids(kind):
    index = pl.read_delta(str(root / "delta" / "artifacts" / "index"))
    return index.filter(pl.col("artifact_type") == kind)["artifact_id"].to_list()

def succeed(step):
    assert step.status == StepStatus.SUCCEEDED, (step.step_name, step.error)
    return step

def save(**values):
    (root / "state.json").write_text(json.dumps(values))

def load():
    return json.loads((root / "state.json").read_text())
"""


def _process(source: str, root: Path, *, installed: bool = True) -> None:
    lines = source.strip("\n").splitlines()
    indent = len(lines[0]) - len(lines[0].lstrip())
    body = "\n".join(line[indent:] for line in lines)
    run_application_process(f"{PRELUDE}\n{body}\n", root, installed=installed)


def _write_mixed_run(root: Path) -> None:
    """Commit notes and CSV files, together in one unit and through a curator."""
    _process(
        """
        import integration_registration_application as application
        with pipeline("mixed") as manager:
            report = succeed(manager.run(application.ApplicationReportGenerator, params={"count": 2, "seed": 7}))
            succeed(manager.run(Merge, inputs={"notes": report.output("notes"), "files": report.output("datasets")}))
            succeed(manager.run(MetricCalculator, inputs={"dataset": report.output("datasets")}))
            save(run=manager.config.pipeline_run_id)
        """,
        root,
    )


def test_unregistered_type_blocks_only_its_own_artifacts(tmp_path: Path) -> None:
    """Runs, lineage and other types stay readable, and the store accepts new work."""
    _write_mixed_run(tmp_path)
    _process(
        """
        run = load()["run"]
        assert run in list_runs(delta)["pipeline_run_id"].to_list()
        assert run_status(delta, run).last_status == StepStatus.SUCCEEDED

        store = ArtifactStore(delta)
        files, notes, (metric, *_) = ids("csv"), ids("application_note"), ids("metric")
        assert len(files) == len(notes) == 2
        assert [parent in files for parent in store.provenance.get_ancestor_ids(metric)] == [True]
        assert set(store.load_type_map([*files, *notes]).values()) == {"csv", "application_note"}
        assert store.get_artifact(files[0]).content
        for step in (0, 1):
            details = inspect_step(delta, step, pipeline_run_id=run)
            unread = details.filter(pl.col("details") == "type not registered")
            assert set(unread["name"]) == {note[:16] for note in notes}
            assert details.height == 4
        assert notes[0][:8] in build_micro_graph(delta).source
        build_macro_graph(delta)

        with pytest.raises(ApplicationRegistrationError, match="application_note.*Load the module"):
            store.get_artifact(notes[0])

        with pipeline("other") as manager:
            report = manager.get_step(0, pipeline_run_id=run)
            merged = manager.get_step(1, pipeline_run_id=run).output("merged")
            measured = succeed(manager.run(MetricCalculator, inputs={"dataset": report.output("datasets")}))
            succeed(manager.run(Merge, inputs={"files": report.output("datasets")}))
            succeed(manager.run(Merge, inputs={"files": files}))
            for blocked in (report.output("notes"), merged, notes):
                step = manager.run(Merge, inputs={"any": blocked})
                assert step.status == StepStatus.FAILED
                assert "Unknown artifact type: 'application_note'" in step.error
            other = manager.config.pipeline_run_id
        save(run=run, other=other)
        """,
        tmp_path,
        installed=False,
    )
    _process(
        """
        import integration_registration_application as application
        store = ArtifactStore(delta)
        assert all(isinstance(store.get_artifact(note), application.ApplicationNote) for note in ids("application_note"))
        with pipeline("back") as manager:
            step = manager.get_step(1, pipeline_run_id=load()["run"])
            succeed(manager.run(Merge, inputs={"all": step.output("merged")}))
        """,
        tmp_path,
    )


def test_resume_and_repair_name_the_table_of_an_unregistered_type(
    tmp_path: Path,
) -> None:
    """Neither can verify such rows, and neither changes the store before it fails."""
    _write_mixed_run(tmp_path)
    _process(
        """
        from artisan.cli import main
        def files():
            return {path: path.read_bytes() for path in (root / "delta").rglob("*") if path.is_file()}
        with pipeline("plain") as manager:
            succeed(manager.run(DataGenerator, params={"count": 1, "seed": 3}))
            plain = manager.config.pipeline_run_id
        before = files()
        with pytest.raises(ApplicationRegistrationError, match="artifacts/application_notes.*Load the module"):
            resume(load()["run"])
        repair = ["store", "repair", "--delta-root", delta, "--staging-root", str(root / "staging")]
        assert main(repair) != 0
        assert main([*repair, "--apply"]) != 0
        assert files() == before
        assert resume(plain) == StepStatus.SUCCEEDED
        """,
        tmp_path,
        installed=False,
    )
    _process(
        """
        from artisan.cli import main
        load_module = ["--load-module", "integration_registration_application"]
        assert main(["store", "repair", "--delta-root", delta, "--staging-root", str(root / "staging"), "--apply", *load_module]) == 0
        assert resume(load()["run"]) == StepStatus.SUCCEEDED
        """,
        tmp_path,
    )


@pytest.mark.parametrize("registered", ["before_open", "after_open"])
def test_type_registered_later_extends_an_existing_store(
    tmp_path: Path, registered: str
) -> None:
    """The next step creates the table; earlier curator output accepts the new type."""
    _process(
        """
        with pipeline("first") as manager:
            files = succeed(manager.run(DataGenerator, params={"count": 2, "seed": 1}))
            succeed(manager.run(Merge, inputs={"files": files.output("datasets")}))
            save(run=manager.config.pipeline_run_id)
        """,
        tmp_path,
        installed=False,
    )
    _process(
        """
        import integration_registration_application as application
        store = ArtifactStore(delta)
        assert store.get_artifact(ids("csv")[0]).content
        assert run_status(delta, load()["run"]).last_status == StepStatus.SUCCEEDED
        assert inspect_step(delta, 1, pipeline_run_id=load()["run"]).height == 2
        assert not note_table.exists()
        """,
        tmp_path,
    )
    register = "import integration_registration_application as application"
    before, after = (register, "") if registered == "before_open" else ("", register)
    _process(
        f"""
        {before or "pass"}
        with pipeline("second") as manager:
            assert note_table.exists() == {registered == "before_open"}
            {after or "pass"}
            merged = manager.get_step(1, pipeline_run_id=load()["run"]).output("merged")
            for expected in (0, 1):
                count = succeed(manager.run(application.ApplicationNoteCounter, inputs={{"dataset": merged}}, skip_cache=True))
                assert note_table.exists()
                succeed(manager.run(application.ApplicationNoteWriter, inputs={{"dataset": merged}}))
                read = ArtifactStore(delta)
                values = {{str(read.get_artifact(item).values) for item in ids("metric")}}
                assert str({{"notes": expected}}) in values
        """,
        tmp_path,
    )


@pytest.mark.parametrize("first", ["read", "repair", "run"])
def test_kill_while_creating_the_table_of_a_new_type_leaves_a_usable_store(
    tmp_path: Path, first: str
) -> None:
    """Delta Lake makes the log folder and a temporary file before the first commit."""
    _process(
        """
        with pipeline("first") as manager:
            succeed(manager.run(DataGenerator, params={"count": 2, "seed": 1}))
        """,
        tmp_path,
        installed=False,
    )
    log = tmp_path / "delta/artifacts/application_notes/_delta_log"
    log.mkdir(parents=True)
    (log / "00000000000000000000.json#1").write_text("{")
    _process(
        f"""
        import integration_registration_application as application
        from fsspec.implementations.local import LocalFileSystem
        from artisan.storage.io.repair import repair_store

        def read():
            store = ArtifactStore(delta)
            assert all(store.get_artifact(file).content for file in ids("csv"))
            assert inspect_step(delta, 0).height == 2

        def repair():
            report = repair_store(fs=LocalFileSystem(), apply=True, **roots)
            assert {{item.classification for item in report.items}} <= {{"complete"}}

        def run():
            with pipeline("second") as manager:
                files = succeed(manager.run(DataGenerator, params={{"count": 2, "seed": 1}}))
                succeed(manager.run(application.ApplicationNoteWriter, inputs={{"dataset": files.output("datasets")}}))
            assert len(ids("application_note")) == 2

        for action in ({first}, read, repair, run, read, repair):
            action()
        """,
        tmp_path,
    )
