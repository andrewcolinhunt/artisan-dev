"""Complete staged deliveries outlive workers without granting acceptance."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from fixtures.retained_acceptance import commit_receipt, open_committer
from fixtures.retained_readers import Backend
from fixtures.retained_results import boundary_artifact, retained_case
from pydantic import ValidationError

from artisan.errors import ArtifactIntegrityError, StoreIntegrityError
from artisan.execution.exceptions import ArtifactValidationError
from artisan.schemas.execution.assignment import (
    StagedDelivery,
)
from artisan.schemas.provenance.projection import BoundaryProjection, RoleOccurrences
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.retained_artifacts import (
    retained_content,
    validate_retained_membership,
)
from artisan.storage.io.retained_seal import (
    DONE_FILENAME,
    load_done_marker,
    stage_retained_result,
    unit_staging_directory,
    validate_outputs,
)


def _assert_same_projection(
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


@pytest.mark.parametrize("kind", ["file", "appendable", "alias", "empty"])
def test_retained_seal_roundtrips_after_scratch_disappears(
    backend_fs: Backend, tmp_path: Path, kind: str
) -> None:
    fs, storage, root = backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    scratch = tmp_path / "worker"
    case = retained_case(scratch, kind=kind)
    before = {
        address: artifact.to_row() for address, artifact in case.artifacts.items()
    }
    completion = case.completion()
    receipt = stage_retained_result(
        f"{root}/staging",
        completion,
        case.projection,
        case.artifacts,
        pipeline_run_id="synthetic-pipeline",
        step_number=7,
        fs=fs,
    )
    if scratch.exists():
        shutil.rmtree(scratch)
    marker = load_done_marker(receipt.done_uri)
    external = kind in {"file", "appendable"}
    assert len(marker.carriers) == (1 if external else 0)
    assert len(marker.external_bindings) == (2 if external else 0)
    if kind == "appendable":
        carrier = marker.carriers[0]
        assert all(
            artifact.content_hash != carrier.digest
            and artifact.size_bytes < carrier.size_bytes
            for artifact in case.artifacts.values()
            if artifact.EXTERNALLY_BACKED
        )
    with pytest.raises(StoreIntegrityError, match="already has done.json"):
        stage_retained_result(
            f"{root}/staging",
            completion,
            case.projection,
            case.artifacts,
            pipeline_run_id="synthetic-pipeline",
            step_number=7,
            fs=fs,
        )
    commit_receipt(committer, receipt)
    accepted = RetainedReader(committer).read_unit(marker.unit_id)
    _assert_same_projection(accepted.projection, case.projection)
    for address, expected_row in before.items():
        actual = accepted.artifacts[address]
        assert actual.to_row() == expected_row
        actual.verify_external_content(fs=fs)


@pytest.mark.parametrize(
    "mutation",
    ["missing_carrier", "truncated_carrier", "corrupt_table", "corrupt_done"],
)
def test_staged_delivery_rejects_missing_or_corrupt_files(
    backend_fs: Backend, tmp_path: Path, mutation: str
) -> None:
    fs, storage, root = backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case = retained_case(tmp_path / "worker")
    receipt = stage_retained_result(
        f"{root}/staging",
        case.completion(),
        case.projection,
        case.artifacts,
        pipeline_run_id="synthetic-pipeline",
        step_number=7,
        fs=fs,
    )
    unit_dir = Path(receipt.done_uri).parent
    marker = load_done_marker(receipt.done_uri)
    if mutation == "missing_carrier":
        (unit_dir / marker.carriers[0].filename).unlink()
    elif mutation == "truncated_carrier":
        (unit_dir / marker.carriers[0].filename).write_bytes(b"short")
    elif mutation == "corrupt_table":
        (unit_dir / marker.tables[0].filename).write_bytes(b"not parquet")
    else:
        Path(receipt.done_uri).write_bytes(b"{broken json")
    with pytest.raises((StoreIntegrityError, ValidationError)):
        commit_receipt(committer, receipt)


@pytest.mark.parametrize("interrupt", [False, True])
def test_separate_worker_death_preserves_only_a_complete_done_marker(
    backend_fs: Backend, tmp_path: Path, interrupt: bool
) -> None:
    fs, storage, root = backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    scratch = tmp_path / "process-worker"
    case = retained_case(tmp_path / "expected")
    completion = case.completion()
    receipt_file = tmp_path / "receipt.json"
    request = {
        "staging_root": f"{root}/staging",
        "scratch": str(scratch),
        "receipt": str(receipt_file),
        "completion": completion.model_dump(mode="json"),
        "storage": storage.model_dump(),
        "pipeline_run_id": "synthetic-pipeline",
        "step_number": 7,
        "interrupt": interrupt,
    }
    tests = Path(__file__).resolve().parents[2]
    process = subprocess.run(
        [sys.executable, "-m", "fixtures.retained_results"],
        check=False,
        input=json.dumps(request),
        text=True,
        capture_output=True,
        timeout=30,
        env={**os.environ, "PYTHONPATH": str(tests)},
    )
    assert process.returncode == (29 if interrupt else 23), process.stderr
    shutil.rmtree(scratch)
    unit_dir = unit_staging_directory(
        f"{root}/staging",
        "synthetic-pipeline",
        completion.delivery.attempt.assignment.step_run_id,
        completion.delivery.attempt.assignment.unit_index,
    )
    if interrupt:
        assert not (unit_dir / DONE_FILENAME).exists()
        assert not receipt_file.exists()
    else:
        receipt = StagedDelivery.model_validate_json(receipt_file.read_text())
        marker = load_done_marker(receipt.done_uri)
        assert len(marker.external_bindings) == 2
        commit_receipt(committer, receipt)
        _assert_same_projection(
            RetainedReader(committer).read_unit(marker.unit_id).projection,
            case.projection,
        )


def test_membership_revalidates_trusted_boundary_content(tmp_path: Path) -> None:
    case = retained_case(tmp_path / "worker", kind="alias")
    changed = boundary_artifact().model_copy(update={"content": b"x\nchanged\n"})
    with pytest.raises(ArtifactIntegrityError):
        validate_retained_membership(
            case.projection,
            {},
            {next(iter(case.boundary)): changed},
        )


@pytest.mark.parametrize("change", ["extra-role", "missing-required", "required-empty"])
def test_validate_outputs_enforces_admitted_root_output_contract(
    tmp_path: Path, change: str
) -> None:
    case = retained_case(tmp_path / "worker")
    if change == "extra-role":
        projection = case.projection.model_copy(
            update={
                "exports": (
                    *case.projection.exports,
                    RoleOccurrences(role="unexpected", occurrences=()),
                )
            }
        )
    else:
        projection = case.projection.model_copy(
            update={
                "exports": ()
                if change == "missing-required"
                else tuple(
                    RoleOccurrences(role=group.role, occurrences=())
                    for group in case.projection.exports
                ),
                "occurrences": tuple(
                    item
                    for item in case.projection.occurrences
                    if item.address in case.projection.boundary_addresses()
                ),
                "support": (),
                "parents": (),
                "associations": (),
                "references": (),
            }
        )
    with pytest.raises((StoreIntegrityError, ArtifactValidationError)):
        validate_outputs(case.recipe, projection)


def test_staging_preserves_omitted_optional_role_without_inventing_empty_membership(
    backend_fs: Backend, tmp_path: Path
) -> None:
    fs, storage, root = backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case = retained_case(tmp_path / "worker")
    projection = case.projection.model_copy(
        update={"exports": case.projection.exports[:1]}
    )
    validate_outputs(case.recipe, projection)
    receipt = stage_retained_result(
        f"{root}/staging",
        case.completion(),
        projection,
        case.artifacts,
        pipeline_run_id="synthetic-pipeline",
        step_number=7,
        fs=fs,
    )
    commit_receipt(committer, receipt)
    accepted = RetainedReader(committer).read_unit(receipt.delivery.delivery_id)
    _assert_same_projection(accepted.projection, projection)
    assert accepted.projection.exports != case.projection.exports


def test_membership_checks_required_references_against_original_relations(
    tmp_path: Path,
) -> None:
    case = retained_case(tmp_path / "worker")
    projection = case.projection.model_copy(
        update={
            "exports": (
                *case.projection.exports,
                RoleOccurrences(role="files", occurrences=case.projection.support),
            ),
            "support": (),
            "references": (),
        }
    )
    staged = retained_content(projection, case.artifacts)
    with pytest.raises(StoreIntegrityError, match="required-reference"):
        validate_retained_membership(projection, staged, case.boundary)


def test_done_marker_rejects_mismatched_recipe_digest(
    backend_fs: Backend, tmp_path: Path
) -> None:
    fs, _, root = backend_fs
    case = retained_case(tmp_path / "worker", kind="alias")
    receipt = stage_retained_result(
        f"{root}/staging",
        case.completion(),
        case.projection,
        case.artifacts,
        pipeline_run_id="synthetic-pipeline",
        step_number=7,
        fs=fs,
    )
    marker = load_done_marker(receipt.done_uri)
    different = case.recipe.model_copy(update={"params_json": '{"changed":true}'})
    with pytest.raises(ValidationError, match="disagrees with its assignment attempt"):
        marker.model_copy(update={"recipe_digest": different.digest})
        # Re-validate via model_validate
        type(marker).model_validate(
            {**marker.model_dump(mode="json"), "recipe_digest": different.digest}
        )
