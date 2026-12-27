"""A streamed delivery seals the same evidence without holding its content."""

from __future__ import annotations

import gc
import json
import weakref
from collections.abc import Iterator
from pathlib import Path

import polars as pl
import pytest
from fixtures.retained_acceptance import open_committer
from fixtures.retained_readers import Backend
from fixtures.retained_results import boundary_artifact
from fixtures.streamed_results import StreamedCase
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import ArtifactIntegrityError, StoreIntegrityError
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
from artisan.schemas.execution.assignment import SealedDelivery
from artisan.schemas.execution.retained_result import StagedResultManifest
from artisan.storage.core.retained_reader import AcceptedArtifact, RetainedReader
from artisan.storage.io.bounded_io import write_parquet_rows
from artisan.storage.io.retained_seal import capture_retained_delivery
from artisan.utils.hashing import (
    canonical_json_bytes,
    compute_content_digest,
    compute_stream_digest,
)

FROM_DATA = {"inputs": ["data"]}


def _csv(value: int) -> CSVArtifact:
    return CSVArtifact.draft(f"value\n{value}\n".encode(), f"{value}.csv", 1)


def _emit(role: str, artifact: Artifact, source: Artifact) -> ArtifactEmission:
    assert source.artifact_id is not None
    return ArtifactEmission(
        role=role, artifact=artifact, sources={"data": [source.artifact_id]}
    )


def _capture(case: StreamedCase, receipt: SealedDelivery):
    return capture_retained_delivery(
        receipt, case.artifacts, expected_recipe=case.recipe, fs=LocalFileSystem()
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
    case: StreamedCase, tmp_path: Path, max_bytes: int
) -> None:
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
        str(tmp_path / "staging"),
        emissions(),
        fs=LocalFileSystem(),
        max_bytes=max_bytes,
    )
    with _capture(case, receipt) as captured:
        projection = captured.projection
        exports = {group.role: group.occurrences for group in projection.exports}
        assert [address.index for address in exports["csv"]] == [0, 1, 2]
        assert [
            captured.artifacts[address].to_row()["content"]
            for address in exports["csv"]
        ] == [b"value\n1\n", b"value\n1\n", b"value\n2\n"]
        assert len(captured.content) == 4
        assert {item.origin_step_number for item in captured.content.values()} == {7}
        produced = {address for members in exports.values() for address in members}
        assert {(edge.source, edge.target) for edge in projection.associations} == {
            (address, target) for address in case.artifacts for target in produced
        }
        assert projection.parents == projection.associations
        assert projection.support == ()
        config_address, file_address = exports["extra"]
        assert {(edge.source, edge.target) for edge in projection.references} == {
            (config_address, target)
            for target in (exports["csv"][2], file_address, *case.artifacts)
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
    with _capture(case, receipt) as captured:
        assert len(captured.carriers) == 2
        assert len(captured.manifest.external_bindings) == 2


def test_stream_releases_each_artifact_and_closes_commands_last(
    case: StreamedCase, tmp_path: Path
) -> None:
    alive: list[weakref.ref[Artifact]] = []

    def emissions() -> Iterator[ArtifactEmission]:
        for value in range(20):
            gc.collect()
            assert sum(item() is not None for item in alive) <= 1
            assert not case.closed
            artifact = _csv(value)
            alive.append(weakref.ref(artifact))
            emission = _emit("csv", artifact, case.inputs["data"][0])
            del artifact
            yield emission
            del emission

    receipt = case.seal(str(tmp_path / "staging"), emissions(), fs=LocalFileSystem())
    assert case.closed
    with _capture(case, receipt) as captured:
        assert len(captured.content) == 20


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
def test_invalid_stream_leaves_no_seal(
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
    assert not list(staging.rglob("retained-result.json"))


def test_stream_requires_an_exact_input_position(tmp_path: Path) -> None:
    source = boundary_artifact()
    case = StreamedCase(
        {"csv": OutputSpec(artifact_type="csv", derives_from=FROM_DATA)},
        {"data": [source, source]},
    )
    with pytest.raises(LineageIntegrityError, match="repeats this artifact"):
        case.seal(
            str(tmp_path / "staging"),
            [_emit("csv", _csv(1), source)],
            fs=LocalFileSystem(),
        )


def test_stream_keeps_input_content_with_the_input(
    case: StreamedCase, tmp_path: Path
) -> None:
    source = case.inputs["data"][0]
    same = CSVArtifact.draft(b"x\n1\n", "input.csv", 1)
    receipt = case.seal(
        str(tmp_path / "staging"), [_emit("csv", same, source)], fs=LocalFileSystem()
    )
    with _capture(case, receipt) as captured:
        assert not captured.content
        (address,) = captured.projection.exports[0].occurrences
        assert captured.artifacts[address] is source


def test_completed_stream_must_belong_to_this_delivery(
    case: StreamedCase, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from fixtures import streamed_results

    stage = streamed_results.stage_streamed_result
    other = StreamedCase(case.outputs, case.inputs)

    def swapped(*args, complete, **kwargs):
        completion = complete()
        delivery = completion.delivery.new(other.attempt())
        return stage(
            *args,
            complete=lambda: completion.model_copy(update={"delivery": delivery}),
            **kwargs,
        )

    monkeypatch.setattr(streamed_results, "stage_streamed_result", swapped)
    with pytest.raises(StoreIntegrityError, match="another delivery"):
        case.seal(
            str(tmp_path / "staging"),
            [_emit("csv", _csv(1), case.inputs["data"][0])],
            fs=LocalFileSystem(),
        )


def _tamper(receipt: SealedDelivery, change: str) -> SealedDelivery:
    """Rewrite staged rows and reseal them, so only their meaning is wrong."""
    directory = Path(receipt.seal_uri).parent
    manifest = StagedResultManifest.model_validate_json(
        Path(receipt.seal_uri).read_bytes()
    )
    name = "retained_occurrences.parquet" if change == "occurrence" else "csvs.parquet"
    path = directory / name
    frame = pl.read_parquet(path)
    rows = frame.rows(named=True)
    if change == "payload":
        rows[-1]["content"] = b"value\n8\n"
    elif change == "missing":
        rows.pop()
    elif change == "extra":
        rows.append(_csv(9).finalize().to_row())
    elif change == "identity":
        rows[-1]["artifact_id"] = "f" * 32
    elif change in {"repeated", "occurrence"}:
        rows.append(rows[-1])
    write_parquet_rows(str(path), rows, dict(frame.schema))
    if change == "carrier":
        first, second = manifest.external_bindings
        bindings = (
            first.model_copy(update={"filename": second.filename}),
            second.model_copy(update={"filename": first.filename}),
        )
        manifest = manifest.model_copy(update={"external_bindings": bindings})
    with path.open("rb") as stream:
        digest, size = compute_stream_digest(stream)
    tables = tuple(
        item.model_copy(
            update={"digest": digest, "size_bytes": size, "row_count": len(rows)}
        )
        if item.filename == name
        else item
        for item in manifest.tables
    )
    manifest = manifest.model_copy(update={"tables": tables})
    encoded = canonical_json_bytes(manifest.model_dump(mode="json"))
    Path(receipt.seal_uri).write_bytes(encoded)
    return receipt.model_copy(update={"seal_digest": compute_content_digest(encoded)})


@pytest.mark.usefixtures("content_reads")
@pytest.mark.parametrize(
    ("change", "error", "message"),
    [
        ("payload", ArtifactIntegrityError, "does not match payload"),
        ("identity", ArtifactIntegrityError, "does not match payload"),
        ("missing", StoreIntegrityError, "must match retained content"),
        ("extra", StoreIntegrityError, "must match retained content"),
        ("repeated", StoreIntegrityError, "repeat a content identity"),
        ("carrier", ArtifactIntegrityError, "failed integrity"),
        ("occurrence", ValueError, "Duplicate producer occurrence"),
    ],
)
def test_capture_refuses_resealed_content(
    case: StreamedCase,
    tmp_path: Path,
    change: str,
    error: type[Exception],
    message: str,
) -> None:
    source = case.inputs["data"][0]

    def emissions() -> Iterator[ArtifactEmission]:
        for value in (1, 2, 3):
            yield _emit("csv", _csv(value), source)
        for content in (b"first", b"second"):
            path = tmp_path / "structure.bin"
            path.write_bytes(content)
            file = FileRefArtifact.draft(
                str(path), compute_content_digest(content), len(content), 1
            )
            yield _emit("extra", file, source)

    receipt = case.seal(str(tmp_path / "staging"), emissions(), fs=LocalFileSystem())
    with _capture(case, receipt) as captured:
        assert len(captured.content) == 5
    with pytest.raises(error, match=message), _capture(case, _tamper(receipt, change)):
        pytest.fail("Changed delivery was captured")


@pytest.mark.usefixtures("content_reads")
def test_accepted_stream_reads_back_exports_in_emission_order(
    raw_backend_fs: Backend, case: StreamedCase
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/delta", fs, storage, initialize=True)
    case.admit(committer)
    source = case.inputs["data"][0]
    emissions = [
        _emit(role, _csv(value), source)
        for value in (3, 1, 2)
        for role in ("extra", "csv")
    ]
    receipt = case.seal(f"{root}/delta/staging", emissions, fs=fs, max_bytes=1)
    plan = committer.accept(receipt)
    assert committer.accept(receipt) == plan
    accepted = RetainedReader(committer).read(receipt)
    expected = [f"value\n{value}\n".encode() for value in (3, 1, 2)]
    for role in ("csv", "extra"):
        assert [
            item.artifact.to_row()["content"] for item in accepted.output(role)
        ] == expected
        for item in accepted.output(role):
            same = AcceptedArtifact(item.reference, item.artifact)
            assert item == same
            assert same == item
        first, second, _ = accepted.output(role)
        assert first != second
        assert first != AcceptedArtifact(first.reference, second.artifact)
    for path in ("artifacts/csvs", TablePath.ARTIFACT_INDEX.value):
        rows = pl.read_delta(
            f"{committer.delta_root}/{path}",
            storage_options=storage.delta_storage_options(),
        )
        assert sorted(rows["origin_step_number"]) == [1, 7, 7, 7]
