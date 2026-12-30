"""Raw registrations persist managed carriers and FileRef rows before curator execution."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from concurrent.futures import CancelledError
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from fixtures.curator_steps import run_curator
from fixtures.retained_acceptance import open_committer
from fixtures.retained_readers import Backend
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import ArtifactIntegrityError
from artisan.operations.curator.ingest_csv import IngestCSV
from artisan.operations.curator.merge import Merge
from artisan.schemas.artifact.file_ref import FileRefArtifact
from artisan.schemas.enums import TablePath
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.fixed_store_view import FixedStoreView, capture_store_snapshot
from artisan.storage.io.carrier_reads import capture_managed_file
from artisan.storage.io.input_registration import (
    RegisteredRawInputs,
    register_raw_inputs,
)
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.utils.hashing import STREAM_CHUNK_BYTES
from artisan.utils.path import uri_join

OWNER = "a" * 32
REGISTRATION_TABLES = (
    "artifacts/file_refs",
    TablePath.ARTIFACT_LOCATIONS.value,
    TablePath.ARTIFACT_INDEX.value,
)


class Interrupted(RuntimeError):
    pass


def _stop_at(event: str) -> Callable[[str], None]:
    def checkpoint(observed: str) -> None:
        if observed == event:
            raise Interrupted(event)

    return checkpoint


def _register(
    committer: RetainedCommitter, backend: Backend, paths: list[str], **kwargs: Any
) -> RegisteredRawInputs:
    return register_raw_inputs(
        committer,
        paths,
        step_run_id=kwargs.pop("step_run_id", OWNER),
        step_number=kwargs.pop("step_number", 3),
        operation_name="IngestCSV",
        storage=backend[1],
        **kwargs,
    )


def _open(backend: Backend, *, initialize: bool = True) -> RetainedCommitter:
    fs, storage, root = backend
    return open_committer(f"{root}/registered", fs, storage, initialize=initialize)


def _source(tmp_path: Path, name: str = "values.csv") -> Path:
    path = tmp_path / name
    path.write_bytes(b"x\n1\n")
    return path


def _view(
    committer: RetainedCommitter, *, unit_inputs: frozenset[str] | None = None
) -> FixedStoreView:
    view = FixedStoreView(committer, capture_store_snapshot(committer))
    view.unit_inputs = unit_inputs
    return view


def _load(
    committer: RetainedCommitter,
    artifact_id: str,
    *,
    unit_inputs: frozenset[str] | None = None,
) -> FileRefArtifact:
    view = _view(committer, unit_inputs=unit_inputs or frozenset({artifact_id}))
    store = ArtifactStore(
        committer.delta_root,
        files_root=committer.files_root,
        fs=committer.fs,
        storage_options=committer.storage_options,
        _view=view,
    )
    result = store.get_artifacts_by_type([artifact_id], "file_ref")[artifact_id]
    assert isinstance(result, FileRefArtifact)
    return result


def test_raw_registration_preserves_order_owns_copies_and_stays_uncommitted(
    backend_fs: Backend, tmp_path: Path
) -> None:
    committer = _open(backend_fs)
    one, two = _source(tmp_path), _source(tmp_path, "other.csv")
    paths = [str(two), str(one), str(two)]
    registered = _register(committer, backend_fs, paths)
    assert [item.uri for item in registered.inputs] == paths
    assert registered.inputs[0].artifact_id == registered.inputs[2].artifact_id
    assert registered.inputs[0].artifact_id != registered.inputs[1].artifact_id
    assert len(registered.artifacts) == 2

    # Unconsumed raw registrations remain invisible to committed_index().
    assert _view(committer).scan(TablePath.ARTIFACT_INDEX).collect().is_empty()
    # Yet the Phase-2 rows exist in the physical tables without duplicates.
    for table in REGISTRATION_TABLES:
        assert committer.scan_table(table).collect().height == 2

    one.write_bytes(b"modified original\n")
    two.unlink()
    for item in registered.inputs:
        assert registered.artifacts[item.artifact_id].origin_step_number == 3
        artifact = _load(committer, item.artifact_id)
        assert artifact.path.startswith(committer.files_root + "/carriers/")
        with capture_managed_file(
            _view(committer, unit_inputs=frozenset({item.artifact_id})), artifact
        ) as captured:
            assert captured.path.read_bytes() == b"x\n1\n"


@pytest.mark.parametrize(
    ("filename", "stem", "extension"),
    [
        ("data.csv", "data", ".csv"),
        ("data.csv.gz", "data", ".csv.gz"),
        ("data.v1.csv.zst", "data", ".v1.csv.zst"),
        (".hidden.csv.gz", ".hidden", ".csv.gz"),
        ("data..csv.gz", "data.", ".csv.gz"),
        ("data.", "data.", ""),
        ("no_extension", "no_extension", ""),
    ],
)
def test_registration_retains_complete_filename_after_source_loss(
    backend_fs: Backend, tmp_path: Path, filename: str, stem: str, extension: str
) -> None:
    committer = _open(backend_fs)
    source = _source(tmp_path, filename)
    registered = _register(committer, backend_fs, [str(source)])
    source.unlink()
    reopened = _open(backend_fs, initialize=False)
    artifact = _load(reopened, registered.inputs[0].artifact_id)
    assert artifact.original_name == stem
    assert artifact.extension == extension
    assert artifact.original_name + artifact.extension == filename
    assert artifact.path.endswith(".bin")
    assert artifact.read_content(fs=reopened.fs) == b"x\n1\n"
    destination = Path(
        artifact.materialize_to(str(tmp_path / "materialized"), fs=reopened.fs)
    )
    assert destination.name == filename
    assert destination.read_bytes() == b"x\n1\n"
    assert artifact.artifact_id == registered.inputs[0].artifact_id


@pytest.mark.parametrize(
    "boundary",
    [
        "captured",
        "phase1_files",
        "table:artifacts/file_refs",
        "table:artifacts/locations",
    ],
)
def test_registration_interruption_recovers_cleanly_on_retry_without_duplicates(
    backend_fs: Backend, tmp_path: Path, boundary: str
) -> None:
    committer = _open(backend_fs)
    source = _source(tmp_path)
    with pytest.raises(Interrupted):
        _register(
            committer, backend_fs, [str(source)] * 2, checkpoint=_stop_at(boundary)
        )
    # Never visible to external readers before a consuming curator settles.
    assert _view(committer).scan(TablePath.ARTIFACT_INDEX).collect().is_empty()

    reopened = _open(backend_fs, initialize=False)
    registered = _register(reopened, backend_fs, [str(source)] * 2)
    source.unlink()
    for path in REGISTRATION_TABLES:
        assert reopened.scan_table(path).collect().height == 1
    assert (
        _load(reopened, registered.inputs[0].artifact_id).read_content(fs=reopened.fs)
        == b"x\n1\n"
    )


def test_cancellation_before_persistence_leaves_no_rows(
    backend_fs: Backend, tmp_path: Path
) -> None:
    committer = _open(backend_fs)
    source = _source(tmp_path)
    captured = False

    def checkpoint(event: str) -> None:
        nonlocal captured
        captured |= event == "captured"

    def check() -> None:
        if captured:
            raise CancelledError

    with pytest.raises(CancelledError):
        _register(
            committer,
            backend_fs,
            [str(source)],
            check_cancelled=check,
            checkpoint=checkpoint,
        )
    for table in REGISTRATION_TABLES:
        assert committer.scan_table(table).collect().is_empty()
    assert not committer.fs.exists(committer.files_root)

    source.write_bytes(b"new acquisition\n")
    registered = _register(committer, backend_fs, [str(source)])
    assert (
        _load(committer, registered.inputs[0].artifact_id).read_content(fs=committer.fs)
        == b"new acquisition\n"
    )


def test_existing_content_retains_original_origin_without_duplication(
    backend_fs: Backend, tmp_path: Path
) -> None:
    committer = _open(backend_fs)
    source = _source(tmp_path)
    first = _register(committer, backend_fs, [str(source)], step_number=3)
    second = _register(
        committer, backend_fs, [str(source)] * 2, step_run_id="b" * 32, step_number=9
    )
    assert second.inputs[0].artifact_id == first.inputs[0].artifact_id
    for path in REGISTRATION_TABLES:
        assert committer.scan_table(path).collect().height == 1
    assert committer.scan_table("artifacts/file_refs").collect()[
        "origin_step_number"
    ].to_list() == [3]
    assert committer.scan_table(TablePath.ARTIFACT_INDEX).collect()[
        "origin_step_number"
    ].to_list() == [3]


def test_all_raw_sources_validate_before_any_registration(
    backend_fs: Backend, tmp_path: Path
) -> None:
    committer = _open(backend_fs)
    source = _source(tmp_path)
    with pytest.raises(ArtifactIntegrityError, match="Invalid raw inputs"):
        _register(committer, backend_fs, [str(source), str(tmp_path / "missing")])
    for table in REGISTRATION_TABLES:
        assert committer.scan_table(table).collect().is_empty()
    assert not committer.fs.exists(committer.files_root)


def test_mixed_local_and_storage_sources_use_individual_filesystems(
    backend_fs: Backend, tmp_path: Path
) -> None:
    committer = _open(backend_fs)
    fs, _, root = backend_fs
    source = _source(tmp_path)
    remote = uri_join(root, "remote.csv")
    fs.pipe_file(remote, b"remote\n2\n")
    registered = _register(committer, backend_fs, [str(source), remote, str(source)])
    assert len(registered.inputs) == 3
    assert len(registered.artifacts) == 2
    assert [
        _load(committer, item.artifact_id).read_content(fs=fs)
        for item in registered.inputs
    ] == [b"x\n1\n", b"remote\n2\n", b"x\n1\n"]


@pytest.mark.parametrize("ingest", [True, False])
def test_raw_inputs_are_registered_and_read_by_a_curator(
    backend_fs: Backend, tmp_path: Path, ingest: bool
) -> None:
    committer = _open(backend_fs)
    source = _source(tmp_path)
    step = run_curator(
        committer,
        IngestCSV if ingest else Merge,
        [str(source), str(source)],
    )
    source.unlink()
    outputs = step.outputs["csv" if ingest else "merged"]
    assert [
        item.artifact.read_content(fs=committer.fs)
        if isinstance(item.artifact, FileRefArtifact)
        else item.artifact.content
        for item in outputs
    ] == [b"x\n1\n"] * 2
    # Once the consuming curator settles, artifacts are visible in committed_index().
    assert not _view(committer).scan(TablePath.ARTIFACT_INDEX).collect().is_empty()


def test_empty_raw_file_has_complete_managed_publication(
    backend_fs: Backend, tmp_path: Path
) -> None:
    committer = _open(backend_fs)
    source = tmp_path / "empty.bin"
    source.write_bytes(b"")
    registered = _register(committer, backend_fs, [str(source)])
    source.unlink()
    loaded = _load(committer, registered.inputs[0].artifact_id)
    assert loaded.size_bytes == 0
    assert loaded.read_content(fs=committer.fs) == b""


def test_failed_source_copy_does_not_publish_partial_registration(
    backend_fs: Backend, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import artisan.storage.io.input_registration_sources as module

    committer = _open(backend_fs)
    one, two = _source(tmp_path), _source(tmp_path, "second.csv")
    digest = module.compute_stream_digest
    calls = 0

    def fail_second(stream: Any, *, destination: Any) -> tuple[str, int]:
        nonlocal calls
        calls += 1
        if calls == 2:
            destination.write(b"partial")
            msg = "synthetic copy failure"
            raise OSError(msg)
        return digest(stream, destination=destination)

    monkeypatch.setattr(module, "compute_stream_digest", fail_second)
    with pytest.raises(ArtifactIntegrityError, match="Cannot capture raw input"):
        _register(committer, backend_fs, [str(one), str(two)])
    for table in REGISTRATION_TABLES:
        assert committer.scan_table(table).collect().is_empty()
    assert not committer.fs.exists(committer.files_root)

    monkeypatch.setattr(module, "compute_stream_digest", digest)
    assert len(_register(committer, backend_fs, [str(one), str(two)]).inputs) == 2


def test_cancellation_interrupts_source_capture_between_bounded_reads(
    backend_fs: Backend, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    committer = _open(backend_fs)
    source = tmp_path / "large.bin"
    source.write_bytes(b"x" * (STREAM_CHUNK_BYTES + 1))
    original = LocalFileSystem.open
    cancelled = False
    reads: list[int] = []

    class ObservedSource:
        def __init__(self, stream: Any) -> None:
            self.stream = stream

        def read(self, size: int = -1) -> bytes:
            nonlocal cancelled
            chunk = self.stream.read(size)
            reads.append(len(chunk))
            cancelled = True
            return chunk

    @contextmanager
    def opened(
        fs: LocalFileSystem, path: str, *args: Any, **kwargs: Any
    ) -> Iterator[Any]:
        with original(fs, path, *args, **kwargs) as stream:
            yield ObservedSource(stream) if path == str(source) else stream

    def check() -> None:
        if cancelled:
            raise CancelledError

    monkeypatch.setattr(LocalFileSystem, "open", opened)
    with pytest.raises(CancelledError):
        _register(committer, backend_fs, [str(source)], check_cancelled=check)
    assert reads == [STREAM_CHUNK_BYTES]
    for table in REGISTRATION_TABLES:
        assert committer.scan_table(table).collect().is_empty()
