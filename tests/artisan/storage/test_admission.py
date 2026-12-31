"""Staged worker input bundles survive scratch loss and detect corrupt files."""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from unittest.mock import patch

import pytest
from fixtures.retained_results import RetainedCase, retained_case
from fsspec import AbstractFileSystem

from artisan.errors import ArtifactIntegrityError, StoreIntegrityError
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.execution_config import ExecutionConfigArtifact
from artisan.schemas.artifact.metric import MetricArtifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import AssignmentAttempt, AssignmentIdentity
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.provenance.occurrence import (
    OccurrenceAddress,
    ReferenceContext,
    RequiredReference,
)
from artisan.schemas.provenance.projection import (
    BoundaryProjection,
    FrozenBoundaryContext,
    FrozenReferences,
)
from artisan.storage.io.admission import (
    admission_directory,
    cleanup_admission_directory,
    load_staged_admission,
    stage_unit_inputs,
)
from artisan.utils.hashing import canonical_json_bytes

type Backend = tuple[AbstractFileSystem, StorageConfig, str]
type BoundaryArtifacts = dict[OccurrenceAddress, Artifact]


def _inputs(
    scratch: Path, kind: str
) -> tuple[ExecutionRecipe, BoundaryProjection, BoundaryArtifacts]:
    case = retained_case(scratch, kind=kind)
    if kind in {"empty", "alias"}:
        return (
            case.recipe,
            case.projection.model_copy(update={"exports": ()}),
            case.boundary,
        )
    graph = OccurrenceGraph()
    config = case.artifacts[case.projection.exports[0].occurrences[0]]
    primary = graph.add_input("config", config)
    members = []
    for index, address in enumerate(case.projection.support):
        member = OccurrenceAddress(
            invocation_id="frozen-context", role="files", index=index
        )
        graph.add_context_input(member, case.artifacts[address])
        members.append(member)
    projection = graph.project(
        {},
        {},
        frozen_context=FrozenBoundaryContext(
            references=(FrozenReferences(source=primary, members=tuple(members)),),
        ),
    )
    recipe = ExecutionRecipe.model_validate(
        case.recipe.model_copy(
            update={
                "inputs": (
                    case.recipe.inputs[0].model_copy(
                        update={
                            "role": "config",
                            "artifact_type": "config",
                            "resolve_references": True,
                        }
                    ),
                ),
            }
        ).model_dump()
    )
    return (
        recipe,
        projection,
        {
            address: graph.nodes[address].artifact
            for address in projection.boundary_addresses()
        },
    )


def _prepare(
    backend_fs: Backend, scratch: Path, *, kind: str = "file"
) -> tuple[
    AdmissionReference, str, str, ExecutionRecipe, BoundaryProjection, BoundaryArtifacts
]:
    fs, _, root = backend_fs
    admissions_root, files_root = f"{root}/staging/admissions", f"{root}/managed"
    recipe, boundary, artifacts = _inputs(scratch, kind)
    attempt = AssignmentAttempt(
        assignment=AssignmentIdentity(step_run_id="a" * 32, unit_index=0),
        attempt=0,
        generation=0,
        recipe_digest=recipe.digest,
        software_digest="c" * 64,
        input_context_digest=boundary.input_context_digest,
    )
    reference = stage_unit_inputs(
        attempt,
        recipe,
        boundary,
        artifacts,
        pipeline_run_id="synthetic-pipeline",
        step_number=7,
        admissions_root=admissions_root,
        files_root=files_root,
        fs=fs,
    )
    return reference, admissions_root, files_root, recipe, boundary, artifacts


@pytest.mark.parametrize("kind", ["file", "appendable", "alias", "empty"])
def test_admission_survives_original_scratch_loss_and_reuses_managed_carriers(
    backend_fs: Backend,
    tmp_path: Path,
    kind: str,
) -> None:
    fs, _, _ = backend_fs
    scratch = tmp_path / "inputs"
    reference, admissions_root, files_root, recipe, boundary, original = _prepare(
        backend_fs, scratch, kind=kind
    )
    rows = {address: artifact.to_row() for address, artifact in original.items()}
    locators = {
        address: getattr(artifact, "path", None)
        for address, artifact in original.items()
    }
    if scratch.exists():
        shutil.rmtree(scratch)
    admission_dir = Path(admission_directory(admissions_root, reference.attempt))
    with load_staged_admission(
        reference, admission_dir=admission_dir, carriers_root=Path(files_root)
    ) as captured:
        assert captured.record.step_number == 7
        assert captured.record.boundary == boundary
        assert captured.artifacts is not None
        assert {
            address: artifact.to_row()
            for address, artifact in captured.artifacts.items()
        } == rows
        assert len(captured.record.carriers) == (
            1 if kind in {"file", "appendable"} else 0
        )
        for artifact in captured.artifacts.values():
            artifact.verify_external_content(fs=fs)
        next_attempt = reference.attempt.model_copy(
            update={"attempt": 1, "generation": 1}
        )
        real_link = os.link

        def forbid_carrier_link(src: str, dst: str) -> None:
            if dst.startswith(files_root):
                msg = "Managed carrier was linked again"
                raise AssertionError(msg)
            real_link(src, dst)

        with patch(
            "artisan.storage.io.publication.os.link", side_effect=forbid_carrier_link
        ):
            repeated = stage_unit_inputs(
                next_attempt,
                recipe,
                boundary,
                captured.artifacts,
                pipeline_run_id="synthetic-pipeline",
                step_number=7,
                admissions_root=admissions_root,
                files_root=files_root,
                fs=fs,
            )
        assert repeated.attempt == next_attempt
    assert {
        address: getattr(artifact, "path", None)
        for address, artifact in original.items()
    } == locators
    cleanup_admission_directory(admissions_root, reference.attempt)
    assert not admission_dir.exists()


@pytest.mark.parametrize("change", ["record", "table", "carrier"])
def test_admission_rejects_changed_required_evidence(
    backend_fs: Backend, tmp_path: Path, change: str
) -> None:
    fs, _, _ = backend_fs
    reference, admissions_root, files_root, _, _, _ = _prepare(
        backend_fs, tmp_path / "inputs"
    )
    admission_dir = Path(admission_directory(admissions_root, reference.attempt))
    with load_staged_admission(
        reference, admission_dir=admission_dir, carriers_root=Path(files_root)
    ) as captured:
        if change == "record":
            path = str(admission_dir / "admission.json")
            data = captured.record.model_dump(mode="json")
            data["step_number"] = 9
            encoded = canonical_json_bytes(data)
        elif change == "table":
            path = str(admission_dir / captured.record.tables[0].filename)
            encoded = b"changed parquet"
        else:
            path = f"{files_root}/{captured.record.carriers[0].relative_path}"
            encoded = b"changed carrier"
    with fs.open(path, "wb") as stream:
        stream.write(encoded)
    with (
        pytest.raises((StoreIntegrityError, ArtifactIntegrityError)),
        load_staged_admission(
            reference, admission_dir=admission_dir, carriers_root=Path(files_root)
        ),
    ):
        pytest.fail("Changed required input evidence was accepted")


def test_admission_rejects_self_consistent_record_from_another_attempt(
    backend_fs: Backend, tmp_path: Path
) -> None:
    reference, admissions_root, files_root, _, _, _ = _prepare(
        backend_fs, tmp_path, kind="empty"
    )
    changed = reference.model_copy(
        update={"attempt": reference.attempt.model_copy(update={"generation": 1})}
    )
    source = (
        Path(admission_directory(admissions_root, reference.attempt)) / "admission.json"
    )
    target_dir = Path(admission_directory(admissions_root, changed.attempt))
    target_dir.mkdir(parents=True, exist_ok=True)
    data = source.read_bytes()
    assert json.loads(data)["step_number"] == 7
    (target_dir / "admission.json").write_bytes(data)
    with (
        pytest.raises(StoreIntegrityError, match="another assignment attempt"),
        load_staged_admission(
            changed, admission_dir=target_dir, carriers_root=Path(files_root)
        ),
    ):
        pytest.fail("Another attempt's immutable record was accepted")


@pytest.mark.parametrize(("materialize", "resolve"), [(True, False), (False, True)])
def test_admission_requires_explicit_empty_config_reference_capture(
    backend_fs: Backend,
    tmp_path: Path,
    materialize: bool,
    resolve: bool,
) -> None:
    fs, _, root = backend_fs
    admissions_root, files_root = f"{root}/staging/admissions", f"{root}/managed"
    recipe = retained_case(tmp_path, kind="alias").recipe
    recipe = recipe.model_copy(
        update={
            "inputs": (
                recipe.inputs[0].model_copy(
                    update={
                        "role": "config",
                        "artifact_type": "config",
                        "materialize": materialize,
                        "resolve_references": resolve,
                    }
                ),
            )
        }
    )
    graph = OccurrenceGraph()
    config = ExecutionConfigArtifact.draft({}, "empty.json", 3).finalize()
    address = graph.add_input("config", config)
    captured = graph.project(
        {},
        {},
        frozen_context=FrozenBoundaryContext(
            references=(FrozenReferences(source=address, members=()),),
        ),
    )
    missing = captured.model_copy(update={"frozen_context": FrozenBoundaryContext()})
    attempt = AssignmentAttempt(
        assignment=AssignmentIdentity(step_run_id="a" * 32, unit_index=0),
        attempt=0,
        generation=0,
        recipe_digest=recipe.digest,
        software_digest="c" * 64,
        input_context_digest=missing.input_context_digest,
    )
    with pytest.raises(ValueError, match="not captured"):
        stage_unit_inputs(
            attempt,
            recipe,
            missing,
            {address: config},
            pipeline_run_id="synthetic-pipeline",
            step_number=7,
            admissions_root=admissions_root,
            files_root=files_root,
            fs=fs,
        )
    attempt = attempt.model_copy(
        update={"input_context_digest": captured.input_context_digest}
    )
    reference = stage_unit_inputs(
        attempt,
        recipe,
        captured,
        {address: config},
        pipeline_run_id="synthetic-pipeline",
        step_number=7,
        admissions_root=admissions_root,
        files_root=files_root,
        fs=fs,
    )
    with load_staged_admission(
        reference,
        admission_dir=Path(admission_directory(admissions_root, attempt)),
        carriers_root=Path(files_root),
    ) as admission:
        assert admission.record.boundary.frozen_context.referenced(address) == ()


def test_nonconfig_required_referents_roundtrip_without_association_query(
    backend_fs: Backend, monkeypatch: pytest.MonkeyPatch
) -> None:
    def policy(
        _artifact: Artifact, context: ReferenceContext
    ) -> tuple[RequiredReference, ...]:
        return tuple(
            RequiredReference(
                address=parent,
                artifact_id=context.artifacts[parent].artifact_id,
                artifact_type=context.artifacts[parent].artifact_type,
            )
            for parent in context.direct_parents
        )

    monkeypatch.setattr(
        ArtifactTypeDef.get("metric"), "required_references", staticmethod(policy)
    )
    graph = OccurrenceGraph()
    primary_artifact = MetricArtifact.draft({"score": 1}, "metric.json", 2).finalize()
    target_artifact = ExecutionConfigArtifact.draft({}, "config.json", 1).finalize()
    primary = graph.add_input("metric", primary_artifact)
    target = graph.add_context_input(
        OccurrenceAddress(invocation_id="upstream", role="config", index=0),
        target_artifact,
    )
    context = FrozenBoundaryContext(
        references=(
            FrozenReferences(
                source=primary, members=(target,), direct_parents=(target,)
            ),
            FrozenReferences(source=target, members=()),
        )
    )
    boundary = graph.project({}, {}, frozen_context=context)
    artifacts = {primary: primary_artifact, target: target_artifact}
    recipe = RetainedCase(boundary, artifacts, {}).recipe
    attempt = AssignmentAttempt(
        assignment=AssignmentIdentity(step_run_id="a" * 32, unit_index=0),
        attempt=0,
        generation=0,
        recipe_digest=recipe.digest,
        software_digest="c" * 64,
        input_context_digest=boundary.input_context_digest,
    )
    fs, _, root = backend_fs
    admissions_root, files_root = f"{root}/staging/admissions", f"{root}/managed"
    reference = stage_unit_inputs(
        attempt,
        recipe,
        boundary,
        artifacts,
        pipeline_run_id="synthetic-pipeline",
        step_number=3,
        admissions_root=admissions_root,
        files_root=files_root,
        fs=fs,
    )
    with load_staged_admission(
        reference,
        admission_dir=Path(admission_directory(admissions_root, attempt)),
        carriers_root=Path(files_root),
    ) as admission:
        assert admission.record.boundary.frozen_context == context
        assert admission.artifacts is not None
        assert set(admission.artifacts) == {primary, target}
        assert not admission.record.boundary.associations
        assert not admission.record.recipe.inputs[0].with_associated
        assert not admission.record.recipe.inputs[0].resolve_references
