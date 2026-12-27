"""External access records retain exact descriptors without acquiring payloads."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from unittest.mock import patch

import pytest
from fixtures.retained_results import RetainedCase
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.external_descriptor import (
    ExternalFile,
    ExternalFilesDescriptor,
    PreparedExternalFiles,
    expected_receipt_digest,
)
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.execution.admission import (
    AdmissionRecord,
    AdmissionReference,
    ManagedArtifactBinding,
    ManagedCarrier,
)
from artisan.schemas.execution.assignment import AssignmentAttempt, AssignmentIdentity
from artisan.schemas.execution.external_access import (
    ExternalAccessBinding,
    ExternalAccessMount,
    ExternalAccessRecord,
)
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.core.store_format import initialize_retained_store
from artisan.storage.io.admission import (
    admission_directory,
    capture_admission,
    publish_admission,
    read_admission_record,
)
from artisan.utils.hashing import canonical_json_bytes, compute_content_digest

pytestmark = pytest.mark.usefixtures("external_artifact_types")


@dataclass(frozen=True)
class ExternalAdmissionCase:
    artifact: Artifact
    recipe: ExecutionRecipe
    boundary: BoundaryProjection
    artifacts: dict[OccurrenceAddress, Artifact]
    attempt: AssignmentAttempt
    access: ExternalAccessRecord
    root: str
    files_root: str


def _case(tmp_path: Path) -> ExternalAdmissionCase:
    from artisan.schemas.external_artifacts import ExternalFilesArtifact

    descriptor = ExternalFilesDescriptor(
        files=(
            ExternalFile(
                path="index.bin",
                content_hash=compute_content_digest(b"index"),
                size_bytes=5,
            ),
        )
    )
    artifact = ExternalFilesArtifact.draft(descriptor=descriptor).finalize()
    graph = OccurrenceGraph()
    address = graph.add_input("database", artifact)
    boundary = graph.project({}, {})
    artifacts = {address: artifact}
    recipe = RetainedCase(boundary, artifacts, {}).recipe
    attempt = AssignmentAttempt(
        assignment=AssignmentIdentity(step_run_id="a" * 32, unit_index=0),
        attempt=0,
        generation=0,
        recipe_digest=recipe.digest,
        software_digest="c" * 64,
        input_context_digest=boundary.input_context_digest,
    )
    prepared = PreparedExternalFiles(
        root=tmp_path / "unavailable-installation",
        descriptor=descriptor,
        receipt_digest=expected_receipt_digest(descriptor),
    )
    assert artifact.artifact_id is not None
    access = ExternalAccessRecord(
        attempt=attempt,
        provider="local",
        bindings=(
            ExternalAccessBinding(artifact_id=artifact.artifact_id, prepared=prepared),
        ),
    )
    root, files_root = str(tmp_path / "store"), str(tmp_path / "managed")
    initialize_retained_store(root, LocalFileSystem())
    return ExternalAdmissionCase(
        artifact, recipe, boundary, artifacts, attempt, access, root, files_root
    )


def _publish(
    case: ExternalAdmissionCase, access: ExternalAccessRecord | None
) -> AdmissionReference:
    return publish_admission(
        case.attempt,
        case.recipe,
        case.boundary,
        case.artifacts,
        step_number=1,
        delta_root=case.root,
        files_root=case.files_root,
        fs=LocalFileSystem(),
        external_access=access,
    )


@pytest.mark.parametrize("provider", ["local", "modal"])
def test_external_admission_retains_descriptor_without_payload_access(
    tmp_path: Path, provider: Literal["local", "modal"]
) -> None:
    case = _case(tmp_path)
    access = ExternalAccessRecord(
        attempt=case.attempt,
        provider=provider,
        bindings=case.access.bindings,
        mounts=(ExternalAccessMount(source_id="vo-example", target=tmp_path),)
        if provider == "modal"
        else (),
    )
    with patch(
        "artisan.storage.io.admission.open_external",
        side_effect=AssertionError("External payload was opened"),
    ):
        reference = _publish(case, access)
        record = read_admission_record(
            reference, delta_root=case.root, fs=LocalFileSystem()
        )
        assert isinstance(record, AdmissionRecord)
        assert record.access_digest == access.digest
        with capture_admission(
            reference,
            delta_root=case.root,
            files_root=case.files_root,
            fs=LocalFileSystem(),
        ) as captured:
            assert isinstance(captured.record, AdmissionRecord)
            assert captured.record.access_digest == access.digest
            assert captured.record == record
            assert captured.external_access == access
            assert captured.record.carriers == captured.record.external_bindings == ()
            assert (
                next(iter(captured.artifacts.values())).to_row()
                == case.artifact.to_row()
            )
    assert not Path(case.files_root).exists()
    assert not case.access.bindings[0].prepared.root.exists()


@pytest.mark.parametrize(
    "change", ["missing", "artifact", "descriptor", "attempt", "extra"]
)
def test_external_admission_rejects_incomplete_or_substituted_access(
    tmp_path: Path, change: str
) -> None:
    case = _case(tmp_path)
    data = case.access.model_dump(mode="json")
    if change == "artifact":
        data["bindings"][0]["artifact_id"] = "e" * 32
    elif change == "descriptor":
        descriptor = ExternalFilesDescriptor(
            files=(ExternalFile(path="other.bin", content_hash="d" * 32, size_bytes=5),)
        )
        data["bindings"][0]["prepared"].update(
            descriptor=descriptor.model_dump(mode="json"),
            receipt_digest=expected_receipt_digest(descriptor),
        )
    elif change == "attempt":
        data["attempt"]["generation"] = 1
    elif change == "extra":
        extra = dict(data["bindings"][0], artifact_id="f" * 32)
        data["bindings"] = sorted(
            [*data["bindings"], extra], key=lambda item: item["artifact_id"]
        )
    access = None if change == "missing" else ExternalAccessRecord.model_validate(data)
    with pytest.raises(
        StoreIntegrityError, match="explicit access|differ from admitted"
    ):
        _publish(case, access)
    assert not Path(case.files_root).exists()


@pytest.mark.parametrize("change", ["digest", "missing", "descriptor"])
def test_external_admission_capture_rejects_changed_access_evidence(
    tmp_path: Path, change: str
) -> None:
    case = _case(tmp_path)
    reference = _publish(case, case.access)
    directory = Path(admission_directory(case.root, case.attempt))
    path = directory / "external-access.json"
    if change == "missing":
        path.unlink()
        expected = FileNotFoundError
    elif change == "digest":
        path.write_bytes(b"{}")
        expected = StoreIntegrityError
    else:
        data = json.loads(path.read_bytes())
        descriptor = ExternalFilesDescriptor(
            files=(ExternalFile(path="wrong.bin", content_hash="d" * 32, size_bytes=5),)
        )
        data["bindings"][0]["prepared"].update(
            descriptor=descriptor.model_dump(mode="json"),
            receipt_digest=expected_receipt_digest(descriptor),
        )
        encoded = canonical_json_bytes(data)
        path.write_bytes(encoded)
        record = json.loads((directory / "admission.json").read_bytes())
        record["access_digest"] = compute_content_digest(encoded)
        admission_bytes = canonical_json_bytes(record)
        (directory / "admission.json").write_bytes(admission_bytes)
        reference = reference.model_copy(
            update={"record_digest": compute_content_digest(admission_bytes)}
        )
        expected = StoreIntegrityError
    with (
        pytest.raises(expected),
        capture_admission(
            reference,
            delta_root=case.root,
            files_root=case.files_root,
            fs=LocalFileSystem(),
        ),
    ):
        pass


def test_external_admission_rejects_reference_inputs_without_access_evidence(
    tmp_path: Path,
) -> None:
    case = _case(tmp_path)
    reference = _publish(case, case.access)
    path = Path(admission_directory(case.root, case.attempt)) / "admission.json"
    data = json.loads(path.read_bytes())
    data["access_digest"] = None
    data["access_artifact_ids"] = []
    encoded = canonical_json_bytes(data)
    path.write_bytes(encoded)
    reference = reference.model_copy(
        update={"record_digest": compute_content_digest(encoded)}
    )
    with pytest.raises(StoreIntegrityError, match="external access"):
        read_admission_record(reference, delta_root=case.root, fs=LocalFileSystem())


def test_admission_canonical_fields_round_trip(tmp_path: Path) -> None:
    case = _case(tmp_path)
    fields = {
        "domain": "artisan.assignment-admission",
        "attempt": case.attempt.model_dump(mode="json"),
        "step_number": 1,
        "recipe": case.recipe.model_dump(mode="json"),
        "boundary": case.boundary.model_dump(mode="json"),
        "tables": [],
        "carriers": [],
        "external_bindings": [],
        "access_digest": None,
        "access_artifact_ids": [],
        "inputs_by_reference": False,
        "view": None,
    }
    encoded = canonical_json_bytes(fields)
    parsed = AdmissionRecord.model_validate_json(encoded)
    assert type(parsed) is AdmissionRecord
    assert canonical_json_bytes(parsed.model_dump(mode="json")) == encoded


def test_admission_record_rejects_partial_extra_or_overlapping_access_fields(
    tmp_path: Path,
) -> None:
    case = _case(tmp_path)
    base = {
        "domain": "artisan.assignment-admission",
        "attempt": case.attempt.model_dump(mode="json"),
        "step_number": 1,
        "recipe": case.recipe.model_dump(mode="json"),
        "boundary": case.boundary.model_dump(mode="json"),
        "tables": [],
        "carriers": [],
        "external_bindings": [],
    }
    with pytest.raises(ValueError, match="Extra inputs"):
        AdmissionRecord.model_validate({**base, "schema_version": 1})
    with pytest.raises(ValueError, match="declared together"):
        AdmissionRecord.model_validate({**base, "access_digest": "a" * 32})
    with pytest.raises(ValueError, match="declared together"):
        AdmissionRecord.model_validate({**base, "access_artifact_ids": ["a" * 32]})
    with pytest.raises(ValueError, match="unique and sorted"):
        AdmissionRecord.model_validate(
            {
                **base,
                "access_digest": "a" * 32,
                "access_artifact_ids": ["b" * 32, "a" * 32],
            }
        )
    carrier = ManagedCarrier(digest="c" * 32, size_bytes=1)
    binding = ManagedArtifactBinding(artifact_id="a" * 32, carrier_digest="c" * 32)
    with pytest.raises(ValueError, match="both managed and external"):
        AdmissionRecord.model_validate(
            {
                **base,
                "carriers": [carrier.model_dump(mode="json")],
                "external_bindings": [binding.model_dump(mode="json")],
                "access_digest": "d" * 32,
                "access_artifact_ids": ["a" * 32],
            }
        )


def test_external_access_mounts_preserve_exact_provider_scope(tmp_path: Path) -> None:
    case = _case(tmp_path)
    mount = ExternalAccessMount(source_id="vo-example", target=tmp_path)
    modal = ExternalAccessRecord(
        attempt=case.attempt,
        provider="modal",
        bindings=case.access.bindings,
        mounts=(mount,),
    )
    assert modal.digest != case.access.digest
    assert modal.bindings == case.access.bindings
    restored = ExternalAccessRecord.model_validate_json(modal.model_dump_json())
    assert restored == modal
    assert restored.digest == modal.digest
    assert restored.model_dump_json() == modal.model_dump_json()
    with pytest.raises(ValueError, match="exactly one"):
        ExternalAccessRecord(
            attempt=case.attempt,
            provider="modal",
            bindings=case.access.bindings,
            mounts=(),
        )
    with pytest.raises(ValueError, match="remote volume"):
        ExternalAccessRecord(
            attempt=case.attempt,
            provider="local",
            bindings=case.access.bindings,
            mounts=(mount,),
        )


@pytest.mark.parametrize("target", ["/models", Path("/models")])
def test_external_access_mount_roundtrips_json(target: str | Path) -> None:
    mount = ExternalAccessMount(source_id="vo-example", target=target)
    restored = ExternalAccessMount.model_validate_json(mount.model_dump_json())
    assert restored == mount
    assert restored.target == Path("/models")
    assert isinstance(restored.target, Path)
    assert ExternalAccessMount.model_validate(mount) == mount
    assert restored.model_dump_json() == mount.model_dump_json()


@pytest.mark.parametrize("json_mode", [False, True])
@pytest.mark.parametrize(
    "target",
    [
        "relative",
        "",
        "/",
        "/model/../other",
        "/model//other",
        "/model/./other",
        "/model/",
        "/model,path",
        "/model:path",
        "/model\x00path",
        "/model\npath",
        "/model\rpath",
        "/model\\path",
    ],
)
def test_external_access_mount_rejects_ambiguous_paths(
    target: str, json_mode: bool
) -> None:
    data = {"source_id": "vo-example", "target": target}
    with pytest.raises(ValueError, match="canonical absolute"):
        if json_mode:
            ExternalAccessMount.model_validate_json(json.dumps(data))
        else:
            ExternalAccessMount.model_validate(data)


@pytest.mark.parametrize("json_mode", [False, True])
@pytest.mark.parametrize("target", [None, 1, ["/models"], {"path": "/models"}])
def test_external_access_mount_rejects_nonpath_targets(
    target: object, json_mode: bool
) -> None:
    data = {"source_id": "vo-example", "target": target}
    with pytest.raises(ValueError, match="absolute filesystem path"):
        if json_mode:
            ExternalAccessMount.model_validate_json(json.dumps(data))
        else:
            ExternalAccessMount.model_validate(data)


@pytest.mark.parametrize("json_mode", [False, True])
@pytest.mark.parametrize("readonly", [False, 1, "true", None])
def test_external_access_mount_requires_literal_readonly(
    readonly: object, json_mode: bool
) -> None:
    data = {"source_id": "vo-example", "target": "/models", "readonly": readonly}
    with pytest.raises(ValueError, match="read-only"):
        if json_mode:
            ExternalAccessMount.model_validate_json(json.dumps(data))
        else:
            ExternalAccessMount.model_validate(data)
