"""A streamed delivery stages the same evidence without holding its content."""

from __future__ import annotations

import gc
import json
import weakref
from collections.abc import Iterator
from pathlib import Path

import polars as pl
import pytest
from fixtures.retained_acceptance import commit_receipt, open_committer
from fixtures.retained_readers import Backend
from fixtures.retained_results import boundary_artifact
from fixtures.streamed_results import StreamedCase
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.execution.exceptions import (
    ArtifactValidationError,
    LineageCompletenessError,
    LineageIntegrityError,
)
from artisan.schemas import (
    AppendableArtifact,
    Artifact,
    ArtifactEmission,
    CSVArtifact,
    ExecutionConfigArtifact,
    FileRefArtifact,
    OutputSpec,
)
from artisan.schemas.enums import TablePath
from artisan.storage.core.retained_reader import AcceptedArtifact, RetainedReader
from artisan.storage.io.retained_seal import load_done_marker
from artisan.utils.hashing import compute_content_digest

FROM_DATA = {"inputs": ["data"]}


def _csv(value: int) -> CSVArtifact:
    return CSVArtifact.draft(f"value\n{value}\n".encode(), f"{value}.csv", 1)


def _emit(role: str, artifact: Artifact, source: Artifact) -> ArtifactEmission:
    assert source.artifact_id is not None
    return ArtifactEmission(
        role=role, artifact=artifact, sources={"data": [source.artifact_id]}
    )


@pytest.fixture
def case() -> StreamedCase:
    return StreamedCase(
        {
            "csv": OutputSpec(artifact_type="csv", derives_from=FROM_DATA),
            "extra": OutputSpec(
                artifact_type="any", required=False, derives_from=FROM_DATA
            ),
        },
        {"data": [boundary_artifact()]},
    )


@pytest.mark.usefixtures("content_reads")
@pytest.mark.parametrize("max_bytes", [1, 16 * 1024 * 1024])
def test_stream_records_occurrences_roles_parents_and_references(
    raw_backend_fs: Backend, case: StreamedCase, tmp_path: Path, max_bytes: int
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/delta", fs, storage, initialize=True)
    source = case.inputs["data"][0]
    path = tmp_path / "structure.bin"
    path.write_bytes(b"structure")
    file = FileRefArtifact.draft(
        str(path), compute_content_digest(b"structure"), 9, 1, original_name="structure"
    )
    referents = [_csv(2).finalize(), file.model_copy(deep=True).finalize(), source]
    config = ExecutionConfigArtifact.draft(
        {
            str(index): {"$artifact": artifact.artifact_id}
            for index, artifact in enumerate(referents)
        },
        "config.json",
        1,
    )

    def emissions() -> Iterator[ArtifactEmission]:
        yield _emit("extra", config, source)
        yield _emit("csv", _csv(1), source)
        yield _emit("extra", file, source)
        path.unlink()
        yield _emit("csv", _csv(1), source)
        yield _emit("csv", _csv(2), source)

    receipt = case.seal(
        f"{root}/delta/staging",
        emissions(),
        fs=fs,
        max_bytes=max_bytes,
    )
    commit_receipt(committer, receipt)
    accepted = RetainedReader(committer).read_unit(receipt.delivery.delivery_id)
    projection = accepted.projection
    exports = {group.role: group.occurrences for group in projection.exports}
    assert [address.index for address in exports["csv"]] == [0, 1, 2]
    assert [
        accepted.artifacts[address].to_row()["content"] for address in exports["csv"]
    ] == [b"value\n1\n", b"value\n1\n", b"value\n2\n"]
    produced = {address for members in exports.values() for address in members}
    assert {accepted.artifacts[addr].origin_step_number for addr in produced} == {7}
    assert {(edge.source, edge.target) for edge in projection.associations} == {
        (address, target)
        for address in case.boundary.boundary_addresses()
        for target in produced
    }
    assert set(projection.parents) == set(projection.associations)
    assert projection.support == ()
    config_address, file_address = exports["extra"]
    assert {(edge.source, edge.target) for edge in projection.references} == {
        (config_address, target)
        for target in (
            exports["csv"][2],
            file_address,
            *case.boundary.boundary_addresses(),
        )
    }


def test_stream_captures_an_external_file_again_as_it_grows(
    case: StreamedCase, tmp_path: Path
) -> None:
    path = tmp_path / "records.jsonl"
    records = [
        json.dumps({"record_id": name, "value": 1}).encode() for name in ("a", "b")
    ]

    def emissions() -> Iterator[ArtifactEmission]:
        yield _emit("csv", _csv(1), case.inputs["data"][0])
        for name, record in zip(("a", "b"), records, strict=True):
            with path.open("ab") as stream:
                stream.write(record + b"\n")
            artifact = AppendableArtifact.draft(
                name, compute_content_digest(record), len(record), 1, str(path)
            )
            yield _emit("extra", artifact, case.inputs["data"][0])

    receipt = case.seal(str(tmp_path / "staging"), emissions(), fs=LocalFileSystem())
    marker = load_done_marker(receipt.done_uri)
    assert len(marker.carriers) == 2
    assert len(marker.external_bindings) == 2


def test_stream_releases_each_artifact(case: StreamedCase, tmp_path: Path) -> None:
    alive: list[weakref.ref[Artifact]] = []

    def emissions() -> Iterator[ArtifactEmission]:
        for value in range(20):
            gc.collect()
            assert sum(item() is not None for item in alive) <= 1
            artifact = _csv(value)
            alive.append(weakref.ref(artifact))
            emission = _emit("csv", artifact, case.inputs["data"][0])
            del artifact
            yield emission
            del emission

    receipt = case.seal(str(tmp_path / "staging"), emissions(), fs=LocalFileSystem())
    marker = load_done_marker(receipt.done_uri)
    csv_table = next(t for t in marker.tables if t.table_path == "artifacts/csvs")
    assert csv_table.row_count == 20


@pytest.mark.parametrize(
    ("problem", "error", "message"),
    [
        ("finalized", ArtifactValidationError, "draft"),
        ("type", ArtifactValidationError, "type mismatch"),
        ("role", ArtifactValidationError, "Unexpected output roles"),
        ("parent", LineageIntegrityError, "non-existent input"),
        ("root", LineageCompletenessError, "missing lineage"),
        ("required", ArtifactValidationError, "Missing required output role"),
        ("failure", RuntimeError, "conversion failed"),
    ],
)
def test_invalid_stream_leaves_no_done_marker(
    case: StreamedCase,
    tmp_path: Path,
    problem: str,
    error: type[Exception],
    message: str,
) -> None:
    source = case.inputs["data"][0]

    def emissions() -> Iterator[ArtifactEmission]:
        yield _emit("extra" if problem == "required" else "csv", _csv(1), source)
        if problem == "finalized":
            yield _emit("csv", _csv(2).finalize(), source)
        elif problem == "type":
            config = ExecutionConfigArtifact.draft({}, "config.json", 1)
            yield _emit("csv", config, source)
        elif problem == "role":
            yield _emit("unknown", _csv(2), source)
        elif problem == "parent":
            yield _emit("csv", _csv(2), _csv(3).finalize())
        elif problem == "root":
            yield ArtifactEmission(role="csv", artifact=_csv(2), sources={})
        elif problem == "failure":
            raise RuntimeError(message)

    staging = tmp_path / "staging"
    with pytest.raises(error, match=message):
        case.seal(str(staging), emissions(), fs=LocalFileSystem())
    assert not list(staging.rglob("done.json"))


def test_commit_refuses_corrupt_or_truncated_streamed_files(
    raw_backend_fs: Backend, case: StreamedCase, tmp_path: Path
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/delta", fs, storage, initialize=True)
    source = case.inputs["data"][0]
    emissions = [_emit("csv", _csv(value), source) for value in (1, 2, 3)]
    receipt = case.seal(f"{root}/delta/staging", emissions, fs=fs)
    unit_dir = Path(receipt.done_uri).parent
    (unit_dir / "csvs.parquet").write_bytes(b"corrupt")
    with pytest.raises(StoreIntegrityError):
        commit_receipt(committer, receipt)


@pytest.mark.usefixtures("content_reads")
def test_accepted_stream_reads_back_exports_in_emission_order(
    raw_backend_fs: Backend, case: StreamedCase
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/delta", fs, storage, initialize=True)
    maker = StreamedCase(
        {"data": OutputSpec(artifact_type="csv", derives_from={"inputs": []})},
        step_run_id="b" * 32,
    )
    maker.admit(committer)
    draft = CSVArtifact.draft(b"x\n1\n", "input.csv", 1)
    made = [ArtifactEmission(role="data", artifact=draft, sources={})]
    commit_receipt(committer, maker.seal(f"{root}/delta/staging", made, fs=fs))
    case.admit(committer)
    source = case.inputs["data"][0]
    emissions = [
        _emit(role, _csv(value), source)
        for value in (3, 1, 2)
        for role in ("extra", "csv")
    ]
    receipt = case.seal(f"{root}/delta/staging", emissions, fs=fs, max_bytes=1)
    assert commit_receipt(committer, receipt, preserve_staging=True) == 1
    assert commit_receipt(committer, receipt) == 0
    accepted = RetainedReader(committer).read_unit(receipt.delivery.delivery_id)
    by_role = {group.role: group.occurrences for group in accepted.outputs}
    expected = [f"value\n{value}\n".encode() for value in (3, 1, 2)]
    for role in ("csv", "extra"):
        assert [item.artifact.to_row()["content"] for item in by_role[role]] == expected
        for item in by_role[role]:
            same = AcceptedArtifact(item.reference, item.artifact)
            assert item == same
            assert same == item
        first, second, _ = by_role[role]
        assert first != second
        assert first != AcceptedArtifact(first.reference, second.artifact)
    for path in ("artifacts/csvs", TablePath.ARTIFACT_INDEX.value):
        rows = pl.read_delta(
            f"{committer.delta_root}/{path}",
            storage_options=storage.delta_storage_options(),
        )
        assert rows["origin_step_number"].to_list() == [7] * 4
