"""Inspection copies preserve accepted assertions without acquiring their authority."""

from __future__ import annotations

import importlib
import shutil
from collections.abc import Callable, Mapping
from enum import StrEnum
from pathlib import Path
from typing import ClassVar

import polars as pl
import pytest
from fixtures.candidate_outputs import prepare_scientific, publish_prepared_step
from fixtures.curator_steps import run_curator
from fixtures.retained_acceptance import commit_receipt, open_committer
from fixtures.retained_results import retained_case
from pydantic import BaseModel

from artisan.errors import ArtifactIntegrityError, StoreIntegrityError
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.curator.merge import Merge
from artisan.orchestration.engine.retained_step_results import StepUnitFailure
from artisan.schemas.artifact.execution_config import ExecutionConfigArtifact
from artisan.schemas.artifact.file_ref import FileRefArtifact
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.artifact_result import ArtifactResult
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage._retained_publication import (
    PublicationExport,
    V2PublicationManifest,
)
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.input_registration import (
    RegisteredRawInputs,
    register_raw_inputs,
)
from artisan.storage.publication import export_publication
from artisan.utils.hashing import compute_content_digest
from artisan.utils.path import uri_join


class ExternalCurator(OperationDefinition):
    """Publish a new external file and a config referring to that content."""

    name = "publication_external_curator"

    class OutputRole(StrEnum):
        config = "config"
        file = "file"

    outputs: ClassVar[dict[str, OutputSpec]] = {
        "config": OutputSpec(artifact_type="config", derives_from={"inputs": []}),
        "file": OutputSpec(artifact_type="file_ref", derives_from={"inputs": []}),
    }

    class Params(BaseModel):
        """Fixture input.

        Attributes:
            source: External file copied into managed curator storage.
        """

        source: Path

    params: Params

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> ArtifactResult:
        payload = self.params.source.read_bytes()
        artifact = FileRefArtifact.draft(
            str(self.params.source),
            compute_content_digest(payload),
            len(payload),
            step_number,
        ).finalize()
        config = ExecutionConfigArtifact.draft(
            {"input": {"$artifact": artifact.artifact_id}}, "config.json", step_number
        )
        return ArtifactResult(
            artifacts={"config": [config], "file": [artifact]},
            lineage={"config": [], "file": []},
        )


@pytest.fixture
def source(tmp_path: Path) -> RetainedReader:
    storage = StorageConfig()
    committer = open_committer(
        str(tmp_path / "source"), storage.filesystem(), storage, initialize=True
    )
    return RetainedReader(committer)


def _export(
    source: RetainedReader, destination: Path, *, redact: list[str]
) -> PublicationExport:
    store = ArtifactStore(
        source.committer.delta_root,
        files_root=source.committer.files_root,
        fs=source.committer.fs,
        storage_options=source.committer.storage_options,
    )
    return export_publication(store, destination, redact=redact)


def _register_files(
    source: RetainedReader,
    paths: list[Path],
    *,
    checkpoint: Callable[[str], None] | None = None,
) -> RegisteredRawInputs:
    return register_raw_inputs(
        source.committer,
        [str(path) for path in paths],
        step_run_id="d" * 32,
        step_number=3,
        operation_name="IngestCSV",
        storage=StorageConfig(),
        checkpoint=checkpoint,
    )


def _input_file(tmp_path: Path, name: str = "input.csv") -> Path:
    path = tmp_path / name
    path.write_bytes(b"x\n1\n")
    return path


def test_a_curator_result_shares_the_carrier_of_its_registered_input(
    source: RetainedReader, tmp_path: Path
) -> None:
    first, second = _input_file(tmp_path), _input_file(tmp_path, "other.csv")
    ingested = run_curator(
        source.committer,
        Merge,
        [str(second), str(first), str(second)],
        step_number=3,
    )
    expected_ids = {item.identity[0] for item in ingested.outputs["merged"]}
    run_curator(
        source.committer,
        Merge,
        {"files": ingested.outputs["merged"]},
        step_number=4,
    )
    first.write_bytes(b"changed original")
    second.unlink()
    publication = _export(
        source, tmp_path / "publication", redact=[str(tmp_path / "source"), str(first)]
    )
    manifest = publication.metadata()
    assert isinstance(manifest, V2PublicationManifest)
    assert len(manifest.carriers) == 1
    assert len(manifest.external_bindings) == 2
    encoded = (publication.directory / "inspection.json").read_text()
    assert str(first) not in encoded
    assert str(second) not in encoded
    assert not list(publication.directory.rglob("_delta_log"))
    shutil.rmtree(source.committer.delta_root)
    moved = tmp_path / "relocated"
    publication.directory.rename(moved)
    with PublicationExport(moved).artifacts() as artifacts:
        assert set(artifacts) == expected_ids
        assert {item.origin_step_number for item in artifacts.values()} == {3}
        for artifact in artifacts.values():
            assert isinstance(artifact, FileRefArtifact)
            assert artifact.read_content() == b"x\n1\n"


@pytest.mark.parametrize(
    "event",
    [
        "captured",
        "phase1_files",
        "table:artifacts/file_refs",
        "table:artifacts/locations",
    ],
)
def test_inspection_never_exposes_uncommitted_raw_registrations(
    source: RetainedReader, tmp_path: Path, event: str
) -> None:
    def interrupt(observed: str) -> None:
        if observed == event:
            msg = "interrupted acquisition"
            raise RuntimeError(msg)

    with pytest.raises(RuntimeError, match="interrupted acquisition"):
        _register_files(source, [_input_file(tmp_path)], checkpoint=interrupt)
    root = Path(source.committer.delta_root)
    before = {
        str(path.relative_to(root)): path.read_bytes()
        for path in root.rglob("*")
        if path.is_file()
    }
    publication = _export(source, tmp_path / "publication", redact=[])
    with publication.artifacts() as artifacts:
        assert not artifacts
    assert {
        str(path.relative_to(root)): path.read_bytes()
        for path in root.rglob("*")
        if path.is_file()
    } == before


@pytest.mark.parametrize(
    "corruption",
    ["missing_carrier", "missing_content_row", "missing_location"],
)
def test_publication_rejects_missing_committed_evidence(
    source: RetainedReader, tmp_path: Path, corruption: str
) -> None:
    committer = source.committer
    run_curator(committer, Merge, [str(_input_file(tmp_path))], step_number=3)
    if corruption == "missing_carrier":
        carriers = [p for p in Path(committer.files_root).rglob("*") if p.is_file()]
        assert carriers
        carriers[0].unlink()
    elif corruption == "missing_content_row":
        path = uri_join(committer.delta_root, "artifacts/file_refs")
        pl.read_delta(path).clear().write_delta(path, mode="overwrite")
        committer.invalidate_handles()
    else:
        path = uri_join(committer.delta_root, TablePath.ARTIFACT_LOCATIONS.value)
        pl.read_delta(path).clear().write_delta(path, mode="overwrite")
        committer.invalidate_handles()
    destination = tmp_path / "publication"
    with pytest.raises(
        (StoreIntegrityError, ArtifactIntegrityError, OSError, ValueError)
    ):
        _export(source, destination, redact=[])
    assert not destination.exists()


def test_publication_rejects_source_change_during_export(
    source: RetainedReader, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from artisan.orchestration.engine import publication_runs as module

    ingested = run_curator(
        source.committer, Merge, [str(_input_file(tmp_path))], step_number=3
    )
    original = module._copy_carrier_from_uri

    def copy_then_append(committer, uri, target, policy):
        result = original(committer, uri, target, policy)
        run_curator(
            source.committer,
            Merge,
            {"files": ingested.outputs["merged"]},
            step_number=4,
        )
        return result

    monkeypatch.setattr(module, "_copy_carrier_from_uri", copy_then_append)
    with pytest.raises(StoreIntegrityError, match="changed during publication export"):
        _export(source, tmp_path / "publication", redact=[])
    assert not (tmp_path / "publication").exists()


@pytest.mark.parametrize("protected", ["identity", "bytes"])
def test_registration_inspection_rejects_protected_redaction(
    source: RetainedReader, tmp_path: Path, protected: str
) -> None:
    ingested = run_curator(
        source.committer, Merge, [str(_input_file(tmp_path))], step_number=3
    )
    artifact_id = ingested.outputs["merged"][0].identity[0]
    redact = artifact_id if protected == "identity" else "x\n1\n"
    with pytest.raises(ValueError, match="protected"):
        _export(source, tmp_path / "publication", redact=[redact])
    assert not (tmp_path / "publication").exists()


@pytest.mark.parametrize("kind", ["file", "appendable", "alias", "empty"])
def test_retained_inspection_is_portable_and_preserves_source_assertions(
    source: RetainedReader, tmp_path: Path, kind: str
) -> None:
    case = retained_case(tmp_path / "worker", kind=kind)
    results, prepared, receipts = prepare_scientific(source.committer, case)
    commit_receipt(source.committer, receipts[0])
    publish_prepared_step(results, prepared)
    publication = _export(
        source,
        tmp_path / "publication",
        redact=["synthetic-secret", str(tmp_path / "source")],
    )
    metadata = publication.metadata()
    assert isinstance(metadata, V2PublicationManifest)
    assert metadata.schema_version == 2
    encoded = (publication.directory / "inspection.json").read_text()
    assert receipts[0].done_uri not in encoded
    assert "synthetic-secret" not in encoded
    assert "sanitized_inspection" in encoded
    assert not list(publication.directory.rglob("done.json"))
    assert not list(publication.directory.rglob("_delta_log"))
    shutil.rmtree(source.committer.delta_root)
    moved = tmp_path / "moved"
    shutil.move(publication.directory, moved)
    publication = PublicationExport(moved)
    with publication.artifacts() as artifacts:
        assert set(artifacts) == {
            item.artifact_id for item in case.projection.occurrences
        }
        for artifact in artifacts.values():
            artifact.verify_external_content()
    assert not any(
        hasattr(publication, name) for name in ("accept", "recover", "cache", "resume")
    )


@pytest.mark.parametrize("protected", ["unit_id", "recipe", "software", "artifact"])
def test_inspection_redaction_cannot_change_protected_evidence(
    source: RetainedReader, tmp_path: Path, protected: str
) -> None:
    case = retained_case(tmp_path / "worker", kind="alias")
    results, prepared, receipts = prepare_scientific(source.committer, case)
    commit_receipt(source.committer, receipts[0])
    publish_prepared_step(results, prepared)
    needles = {
        "unit_id": receipts[0].delivery.delivery_id,
        "recipe": receipts[0].delivery.attempt.recipe_digest,
        "software": receipts[0].delivery.attempt.software_digest,
        "artifact": case.projection.occurrences[0].artifact_id,
    }
    destination = tmp_path / "publication"
    with pytest.raises(ValueError, match="protected"):
        _export(source, destination, redact=[needles[protected]])
    assert not destination.exists()
    assert (
        source.read_unit(receipts[0].delivery.delivery_id).projection == case.projection
    )


def test_curator_owned_file_and_reference_support_survive_relocation(
    source: RetainedReader, tmp_path: Path
) -> None:
    path = tmp_path / "original.bin"
    payload = b"curator-owned external content\n"
    path.write_bytes(payload)
    original = run_curator(source.committer, ExternalCurator, params={"source": path})
    run_curator(
        source.committer, Merge, {"selected": original.outputs["config"]}, step_number=9
    )
    path.unlink()
    publication = _export(source, tmp_path / "publication", redact=[])
    shutil.rmtree(source.committer.delta_root)
    moved = tmp_path / "moved"
    shutil.move(publication.directory, moved)
    with PublicationExport(moved).artifacts() as artifacts:
        assert len(artifacts) == 2
        file = next(
            value for value in artifacts.values() if isinstance(value, FileRefArtifact)
        )
        assert Path(file.path).read_bytes() == payload


def test_inspection_metadata_requires_no_recorded_name_imports(
    source: RetainedReader, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = retained_case(tmp_path / "worker", kind="alias")
    results, prepared, receipts = prepare_scientific(source.committer, case)
    commit_receipt(source.committer, receipts[0])
    publish_prepared_step(results, prepared)
    publication = _export(source, tmp_path / "publication", redact=[])
    monkeypatch.setattr(
        importlib,
        "import_module",
        lambda *args, **kwargs: pytest.fail("Inspection imported recorded code"),
    )
    manifest = publication.metadata()
    assert isinstance(manifest, V2PublicationManifest)
    assert manifest.units.row_count == 1


def test_inspection_rejects_unlisted_files_and_modified_carrier(
    source: RetainedReader, tmp_path: Path
) -> None:
    case = retained_case(tmp_path / "worker", kind="file")
    results, prepared, receipts = prepare_scientific(source.committer, case)
    commit_receipt(source.committer, receipts[0])
    publish_prepared_step(results, prepared)
    publication = _export(source, tmp_path / "publication", redact=[])
    extra = publication.directory / "unlisted"
    extra.write_text("unexpected")
    with pytest.raises(StoreIntegrityError, match="inventory"):
        publication.metadata()
    extra.unlink()
    carrier = publication.metadata().carriers[0]
    (publication.directory / carrier.relative_path).write_bytes(b"changed")
    with pytest.raises(StoreIntegrityError, match="carrier"), publication.artifacts():
        pytest.fail("Changed carrier was hydrated")


def test_step_and_unit_errors_are_redacted_with_explicit_evidence(
    source: RetainedReader, tmp_path: Path
) -> None:
    case = retained_case(tmp_path / "worker", kind="alias")
    results, prepared, receipts = prepare_scientific(source.committer, case, count=2)
    commit_receipt(source.committer, receipts[0])
    publish_prepared_step(
        results,
        prepared,
        failures={1: StepUnitFailure(error="synthetic-private diagnostic failure")},
    )
    publication = _export(
        source, tmp_path / "publication", redact=["synthetic-private"]
    )
    manifest = publication.metadata()
    assert isinstance(manifest, V2PublicationManifest)
    assert manifest.redactions
    assert any(
        item.location == "unit" and item.field == "error"
        for item in manifest.redactions
    )
    assert any(
        item.location == "lifecycle" and item.field == "error"
        for item in manifest.redactions
    )
    units_df = pl.read_parquet(publication.directory / manifest.units.filename)
    errors = [e for e in units_df["error"].to_list() if e is not None]
    assert errors == ["[redacted] diagnostic failure"]
    assert (
        "synthetic-private"
        not in (publication.directory / "inspection.json").read_text()
    )


def test_curator_inspection_copies_carriers_owned_by_another_source(
    source: RetainedReader, tmp_path: Path
) -> None:
    case = retained_case(tmp_path / "worker", kind="file")
    results, prepared, receipts = prepare_scientific(source.committer, case)
    commit_receipt(source.committer, receipts[0])
    publish_prepared_step(results, prepared)
    accepted = source.read_unit(receipts[0].delivery.delivery_id)
    merged = run_curator(
        source.committer,
        Merge,
        {
            "passthrough": tuple(
                item for group in accepted.outputs for item in group.occurrences
            )
        },
    )
    merged_ids = {item.identity[0] for item in merged.outputs["merged"]}
    publication = _export(source, tmp_path / "publication", redact=[])
    manifest = publication.metadata()
    assert len(manifest.carriers) == 1
    shutil.rmtree(source.committer.delta_root)
    with publication.artifacts() as artifacts:
        assert merged_ids <= set(artifacts)
    (publication.directory / manifest.carriers[0].relative_path).write_bytes(b"changed")
    with pytest.raises(StoreIntegrityError, match="carrier"), publication.artifacts():
        pytest.fail("Modified carrier was hydrated")
