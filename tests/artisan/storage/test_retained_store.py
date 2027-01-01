"""Complete private store initialization stays separate from reads and recovery."""

from __future__ import annotations

import hashlib
from pathlib import Path

import polars as pl
import pytest
from fixtures.curator_steps import run_curator
from fixtures.retained_acceptance import admit_case, commit_receipt
from fixtures.retained_readers import Backend
from fsspec import AbstractFileSystem

from artisan.errors import IncompatibleStoreError, StoreIntegrityError
from artisan.operations.curator.merge import Merge
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.artifact.csv import CSVArtifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.core.fixed_store_view import FixedStoreView, capture_store_snapshot
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.core.store_format import initialize_retained_store
from artisan.storage.core.table_schemas import FRAMEWORK_SCHEMAS, get_physical_schema
from artisan.storage.io.delta_files import create_delta_table
from artisan.storage.io.retained_store import (
    create_retained_store,
    open_configured_store,
    open_retained_store,
    resolve_store_files_root,
)
from artisan.utils.path import uri_join


def _objects(fs: AbstractFileSystem, root: str) -> dict[str, str]:
    if not fs.exists(root):
        return {}
    found = {}
    for path in fs.find(root):
        with fs.open(path, "rb", cache_type="none") as stream:
            found[path] = hashlib.file_digest(stream, "sha256").hexdigest()
    return found


def _assert_projections_match(
    actual: BoundaryProjection, expected: BoundaryProjection
) -> None:
    assert actual.boundary_inputs == expected.boundary_inputs
    assert actual.exports == expected.exports
    assert actual.support == expected.support
    assert actual.frozen_context == expected.frozen_context
    assert set(actual.occurrences) == set(expected.occurrences)
    assert set(actual.input_attribution) == set(expected.input_attribution)
    assert set(actual.parents) == set(expected.parents)
    assert set(actual.associations) == set(expected.associations)
    assert set(actual.references) == set(expected.references)


@pytest.mark.parametrize("custom_files", [False, True])
def test_configured_open_uses_local_default_or_explicit_files_without_writes(
    tmp_path: Path, custom_files: bool
) -> None:
    root = str(tmp_path / "delta")
    files = str(tmp_path / ("custom-files" if custom_files else "files"))
    fs = StorageConfig().filesystem()
    create_retained_store(root, files, fs=fs)
    before = _objects(fs, root)
    opened = open_configured_store(root, files_root=files if custom_files else None)
    assert (opened.delta_root, opened.files_root) == (root, files)
    assert _objects(fs, root) == before
    assert not fs.exists(files)


@pytest.mark.parametrize(
    ("root", "files", "protocol", "message"),
    [
        (
            "memory://test/delta",
            None,
            "memory",
            "Remote pipeline stores are currently unsupported",
        ),
        (
            "memory://test/delta",
            "/local/files",
            "memory",
            "Remote pipeline stores are currently unsupported",
        ),
        (
            "/local/delta",
            "memory://test/files",
            "file",
            "Remote pipeline store roots are currently unsupported",
        ),
        (" ", None, "file", "nonempty"),
        ("/local/delta", " ", "file", "nonempty"),
        ("file:///local/delta?token=synthetic", None, "file", "credentials"),
        (
            "s3://user:secret@bucket",
            "s3://bucket/files",
            "s3",
            "Remote pipeline stores are currently unsupported",
        ),
        (
            "s3://bucket?token=synthetic",
            "s3://bucket/files",
            "s3",
            "Remote pipeline stores are currently unsupported",
        ),
    ],
)
def test_configured_open_rejects_invalid_binding_before_filesystem_creation(
    monkeypatch: pytest.MonkeyPatch,
    root: str,
    files: str | None,
    protocol: str,
    message: str,
) -> None:
    def forbidden(_storage: StorageConfig) -> AbstractFileSystem:
        pytest.fail("Invalid read binding reached filesystem construction")

    monkeypatch.setattr(StorageConfig, "filesystem", forbidden)
    with pytest.raises(ValueError, match=message):
        open_configured_store(
            root, files_root=files, storage=StorageConfig(protocol=protocol)
        )


def test_configured_open_does_not_initialize_missing_store(tmp_path: Path) -> None:
    root = tmp_path / "missing"
    with pytest.raises(IncompatibleStoreError, match="manifest"):
        open_configured_store(str(root))
    assert not root.exists()


def _pending_step() -> StepStartRecord:
    return StepStartRecord(
        step_run_id="a" * 32,
        step_number=0,
        step_name="pending",
        operation_class="synthetic.Pending",
        params_json="{}",
        input_refs_json="{}",
        compute_backend="local",
        compute_options_json="{}",
        output_roles_json="[]",
        output_types_json="{}",
    )


@pytest.fixture
def application_type(monkeypatch: pytest.MonkeyPatch) -> type[ArtifactTypeDef]:
    monkeypatch.setattr(ArtifactTypeDef, "_registry", dict(ArtifactTypeDef._registry))
    monkeypatch.setattr(ArtifactTypes, "_registry", dict(ArtifactTypes._registry))
    monkeypatch.setattr(ArtifactTypes, "OPEN_STORE_CSV", None, raising=False)

    class ApplicationCSV(CSVArtifact):
        artifact_type: str = "open_store_csv"

    class ApplicationCSVType(ArtifactTypeDef):
        key = "open_store_csv"
        table_path = "artifacts/open_store_csv"
        model = ApplicationCSV

    return ApplicationCSVType


def _index_artifact(root: str, storage: StorageConfig, artifact_type: str) -> None:
    pl.DataFrame(
        [
            {
                "artifact_id": hashlib.md5(artifact_type.encode()).hexdigest(),
                "artifact_type": artifact_type,
                "origin_step_number": 0,
                "metadata": None,
            }
        ],
        schema=get_physical_schema(TablePath.ARTIFACT_INDEX),
    ).write_delta(
        uri_join(root, TablePath.ARTIFACT_INDEX),
        mode="append",
        storage_options=storage.delta_storage_options(),
    )


def test_new_type_reads_as_empty_until_the_next_writer_creates_its_table(
    raw_backend_fs: Backend, application_type: type[ArtifactTypeDef]
) -> None:
    fs, storage, base = raw_backend_fs
    root, files = f"{base}/candidate", f"{base}/managed"
    options = storage.delta_storage_options()
    create_retained_store(root, files, fs=fs, storage_options=options)
    _index_artifact(root, storage, "csv")
    path = uri_join(root, application_type.table_path)
    fs.rm(path, recursive=True)
    before = _objects(fs, root)

    opened = open_retained_store(root, files, fs=fs, storage_options=options)
    assert opened.scan_table(application_type.table_path).collect().is_empty()
    assert _objects(fs, root) == before

    create_retained_store(root, files, fs=fs, storage_options=options)
    created = _objects(fs, root)
    assert before.items() <= created.items()
    assert all(item.startswith(path) for item in created.keys() - before.keys())
    create_retained_store(root, files, fs=fs, storage_options=options)
    assert _objects(fs, root) == created


def test_step_admission_creates_the_table_of_a_type_registered_after_opening(
    tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    fs = StorageConfig().filesystem()
    committer = create_retained_store(
        str(tmp_path / "delta"), str(tmp_path / "files"), fs=fs
    )
    table = tmp_path / "delta" / "artifacts" / "open_store_csv"
    request.getfixturevalue("application_type")
    assert not table.exists()
    RetainedStepTracker(committer, "store-test").create_attempt(_pending_step())
    assert table.exists()


def test_create_and_open_validate_all_registered_tables_without_writes(
    raw_backend_fs: Backend, application_type: type[ArtifactTypeDef]
) -> None:
    fs, storage, base = raw_backend_fs
    root, files = f"{base}/candidate", f"{base}/custom-managed-files"
    options = storage.delta_storage_options() or {}
    created = create_retained_store(root, files, fs=fs, storage_options=options)
    options["unused_caller_mutation"] = "detached"
    assert "unused_caller_mutation" not in created.storage_options
    paths = {
        *(item.table_path for item in ArtifactTypeDef.get_all().values()),
        *(table.value for table in FRAMEWORK_SCHEMAS),
    }
    assert application_type.table_path in paths
    assert all(fs.exists(uri_join(root, path, "_delta_log")) for path in paths)
    before = _objects(fs, root)
    opened = open_retained_store(
        root, files, fs=fs, storage_options=storage.delta_storage_options()
    )
    assert (opened.delta_root, opened.files_root) == (root, files)
    assert opened.fs is fs
    assert _objects(fs, root) == before
    assert not fs.exists(files)


def test_explicit_create_finishes_same_domain_interrupted_initialization(
    raw_backend_fs: Backend,
) -> None:
    fs, storage, base = raw_backend_fs
    root, files = f"{base}/candidate", f"{base}/managed"
    options = storage.delta_storage_options()
    initialize_retained_store(root, fs)
    create_delta_table(
        uri_join(root, TablePath.STEPS.value),
        FRAMEWORK_SCHEMAS[TablePath.STEPS],
        storage_options=options,
    )
    before = _objects(fs, root)
    with pytest.raises(StoreIntegrityError, match="missing required table"):
        open_retained_store(root, files, fs=fs, storage_options=options)
    assert _objects(fs, root) == before
    create_retained_store(root, files, fs=fs, storage_options=options)
    completed = _objects(fs, root)
    assert before.items() <= completed.items()
    create_retained_store(root, files, fs=fs, storage_options=options)
    assert _objects(fs, root) == completed


def test_create_does_not_repair_a_missing_table_after_lifecycle_data(
    raw_backend_fs: Backend,
) -> None:
    fs, storage, base = raw_backend_fs
    root, files = f"{base}/candidate", f"{base}/managed"
    committer = create_retained_store(
        root, files, fs=fs, storage_options=storage.delta_storage_options()
    )
    RetainedStepTracker(committer, "store-test").create_attempt(_pending_step())
    fs.rm(uri_join(root, TablePath.PROVENANCE_OCCURRENCES.value), recursive=True)
    before = _objects(fs, root)
    with pytest.raises(StoreIntegrityError, match="after store data"):
        create_retained_store(
            root, files, fs=fs, storage_options=storage.delta_storage_options()
        )
    assert _objects(fs, root) == before


@pytest.mark.parametrize(
    ("table", "changed"),
    [
        (TablePath.STEPS.value, "missing"),
        (TablePath.STEPS.value, "schema"),
        (TablePath.UNITS.value, "missing"),
        (TablePath.UNITS.value, "schema"),
        (TablePath.PROVENANCE_OCCURRENCES.value, "missing"),
        (TablePath.PROVENANCE_OCCURRENCES.value, "schema"),
        (TablePath.ARTIFACT_INDEX.value, "missing"),
        (TablePath.ARTIFACT_INDEX.value, "schema"),
        (ArtifactTypeDef.get("csv").table_path, "schema"),
    ],
)
def test_open_rejects_missing_or_changed_required_table_without_repair(
    raw_backend_fs: Backend, table: str, changed: str
) -> None:
    fs, storage, base = raw_backend_fs
    root, files = f"{base}/candidate", f"{base}/managed"
    create_retained_store(
        root, files, fs=fs, storage_options=storage.delta_storage_options()
    )
    _index_artifact(root, storage, "csv")
    path = uri_join(root, table)
    fs.rm(path, recursive=True)
    if changed == "schema":
        pl.DataFrame(schema={"wrong": pl.String}).write_delta(
            path, storage_options=storage.delta_storage_options()
        )
    before = _objects(fs, root)
    with pytest.raises(
        StoreIntegrityError, match="missing required table|schema does not match"
    ):
        open_retained_store(
            root, files, fs=fs, storage_options=storage.delta_storage_options()
        )
    assert _objects(fs, root) == before
    if changed == "schema":
        fs.rm(uri_join(root, TablePath.ARTIFACT_LOCATIONS), recursive=True)
        before = _objects(fs, root)
        with pytest.raises(StoreIntegrityError, match="schema does not match"):
            create_retained_store(
                root, files, fs=fs, storage_options=storage.delta_storage_options()
            )
        assert _objects(fs, root) == before


@pytest.mark.parametrize("kind", ["legacy", "unlabeled", "publication", "inspection"])
def test_foreign_and_inspection_roots_reject_without_mutation(
    raw_backend_fs: Backend, kind: str
) -> None:
    fs, storage, base = raw_backend_fs
    root = f"{base}/candidate"
    if kind == "legacy":
        fs.makedirs(uri_join(root, "_artisan"), exist_ok=True)
        with fs.open(uri_join(root, "_artisan/store.json"), "wb") as stream:
            stream.write(b'{"store_format":9,"artifact_identity":1,"cache_identity":3}')
        expected_match = "Unsupported legacy store manifest"
    elif kind == "publication":
        initialize_retained_store(root, fs)
        with fs.open(uri_join(root, "_artisan/publication.json"), "wb") as stream:
            stream.write(b'{"purpose":"sanitized_inspection"}')
        expected_match = "Inspection stores are read-only"
    else:
        fs.makedirs(root, exist_ok=True)
        filename = "inspection.json" if kind == "inspection" else "existing.bin"
        with fs.open(uri_join(root, filename), "wb") as stream:
            stream.write(b"existing bytes")
        expected_match = (
            "Inspection stores are read-only"
            if kind == "inspection"
            else "no manifest|nonempty"
        )
    before = _objects(fs, root)
    for action in (open_retained_store, create_retained_store):
        with pytest.raises(IncompatibleStoreError, match=expected_match):
            action(
                root,
                f"{base}/managed",
                fs=fs,
                storage_options=storage.delta_storage_options(),
            )
        assert _objects(fs, root) == before


def test_reopened_custom_files_root_preserves_scientific_and_curator_outputs(
    raw_backend_fs: Backend, tmp_path: Path
) -> None:
    fs, storage, base = raw_backend_fs
    root, files = f"{base}/candidate", f"{base}/managed-elsewhere"
    committer = create_retained_store(
        root, files, fs=fs, storage_options=storage.delta_storage_options()
    )
    _, external = admit_case(committer, tmp_path / "file", kind="file")
    commit_receipt(committer, external)
    unit_id = external.delivery.delivery_id
    original = RetainedReader(committer).read_unit(unit_id).outputs[0].occurrences[0]
    step = run_curator(committer, Merge, {"first": (original,), "second": (original,)})
    before = _objects(fs, root), _objects(fs, files)
    reopened = open_retained_store(
        root, files, fs=fs, storage_options=storage.delta_storage_options()
    )
    assert (_objects(fs, root), _objects(fs, files)) == before
    reopened_result = RetainedReader(reopened).read_unit(unit_id)
    assert reopened_result.support
    assert reopened_result.outputs[0].occurrences[0] == original
    (outputs,) = read_current_step_outputs(reopened, step.step_run_id)
    assert outputs.occurrences == step.outputs["merged"]
    assert fs.exists(files)
    assert not fs.exists(f"{root}/files")


def test_open_leaves_incomplete_and_orphan_staged_evidence_unchanged(
    raw_backend_fs: Backend, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs, storage, base = raw_backend_fs
    root, files = f"{base}/candidate", f"{base}/managed"
    committer = create_retained_store(
        root, files, fs=fs, storage_options=storage.delta_storage_options()
    )
    case, selected = admit_case(committer, tmp_path / "selected", kind="file")
    _, orphan = admit_case(committer, tmp_path / "orphan", kind="file", unit_index=1)

    def stop(stage: str, _table_path: str | None) -> None:
        if stage == "phase2_index":
            message = "interrupted selected publication"
            raise RuntimeError(message)

    monkeypatch.setattr(committer, "_checkpoint", stop)
    with pytest.raises(RuntimeError, match="interrupted selected publication"):
        commit_receipt(committer, selected)
    before = _objects(fs, root), _objects(fs, files)
    reopened = open_retained_store(
        root, files, fs=fs, storage_options=storage.delta_storage_options()
    )
    assert (_objects(fs, root), _objects(fs, files)) == before
    # Unsettled unit is invisible to both FixedStoreView and RetainedReader.
    view = FixedStoreView(reopened, capture_store_snapshot(reopened))
    assert view.committed_index().collect().is_empty()
    with pytest.raises(StoreIntegrityError, match=r"Settled unit\(s\) not found"):
        RetainedReader(reopened).read_unit(selected.delivery.delivery_id)
    assert fs.exists(selected.done_uri)
    assert fs.exists(orphan.done_uri)

    # Retrying the interrupted unit settles it without touching the orphan.
    commit_receipt(reopened, selected)
    _assert_projections_match(
        RetainedReader(reopened).read_unit(selected.delivery.delivery_id).projection,
        case.projection,
    )
    assert fs.exists(orphan.done_uri)


def test_resolve_store_files_root_accepts_pathlike(tmp_path: Path) -> None:
    delta_root = tmp_path / "delta"
    custom_files = tmp_path / "custom-files"
    assert resolve_store_files_root(delta_root, None, protocols="file") == str(
        tmp_path / "files"
    )
    assert resolve_store_files_root(delta_root, custom_files, protocols="file") == str(
        custom_files
    )
