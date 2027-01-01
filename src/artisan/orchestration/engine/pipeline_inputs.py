"""Freeze submission inputs and resolve exact sources after pending ownership."""

from __future__ import annotations

import os
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.execution.inputs._validation import is_hex_id
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.orchestration.engine.current_outputs import (
    StepAttemptOutputs,
    read_exact_step_outputs,
)
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.file_ref import FileRefArtifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.output_reference import (
    OutputReference,
    StoreIdentity,
)
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.schemas.orchestration.step_state import StepState
from artisan.schemas.provenance.projection import AcceptedOccurrence
from artisan.schemas.specs.input_defaults import capture_input_defaults
from artisan.schemas.specs.input_spec import InputSpec
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.retained_reader import (
    AcceptedArtifact,
    AssociationQuery,
    RetainedReader,
    StoredArtifact,
)
from artisan.storage.core.step_history import current_step_state, read_step_attempt
from artisan.storage.io.input_registration import register_raw_inputs
from artisan.storage.io.retained_commit import RetainedCommitter

type InputMember = (
    OutputReference | str | os.PathLike[str] | Artifact | AcceptedArtifact
)
type PipelineInputs = (
    Mapping[str, OutputReference | Sequence[InputMember]]
    | Sequence[OutputReference]
    | Sequence[str | os.PathLike[str]]
    | None
)

type FrozenMember = OutputReference | str | Artifact | AcceptedArtifact
type ResolvedMember = str | Artifact | AcceptedArtifact


def raw_path_input_role(definition: object) -> str | None:
    """Return the single FILE_REF input role of an ingestion curator, or None."""
    if not (
        isinstance(definition, type)
        and issubclass(definition, OperationDefinition)
        and definition._kind() == "curator"
        and not getattr(definition, "runtime_defined_inputs", False)
        and len(definition.inputs) == 1
    ):
        return None
    ((role, spec),) = definition.inputs.items()
    return role if spec.artifact_type == ArtifactTypes.FILE_REF else None


def _raw_path_string(value: object) -> str | None:
    if isinstance(value, str):
        return value
    if isinstance(value, os.PathLike):
        fspath = os.fspath(value)
        return fspath if isinstance(fspath, str) else None
    return None


@dataclass(frozen=True)
class StoredInput:
    """One input whose content stays in the store, with its producer if known."""

    artifact_id: str
    artifact_type: str
    producer: AcceptedOccurrence | None = None

    def association(self, artifact_type: str) -> AssociationQuery:
        return AssociationQuery(self.producer or self.artifact_id, artifact_type)


@dataclass(frozen=True)
class FrozenInputRole:
    role: str
    members: tuple[FrozenMember, ...]


@dataclass(frozen=True)
class FrozenPipelineInputs:
    """Detached caller containers; source resolution never follows later retries."""

    roles: tuple[FrozenInputRole, ...] = ()
    raw_paths: tuple[str, ...] | None = None
    raw_path_role: str = "file"

    @property
    def dependency_step_run_ids(self) -> tuple[str, ...]:
        return tuple(
            dict.fromkeys(
                member.source.step_run_id
                for group in self.roles
                for member in group.members
                if isinstance(member, OutputReference)
            )
        )

    def diagnostic_data(self) -> dict[str, object]:
        if self.raw_paths is not None:
            return {"raw_paths": list(self.raw_paths)}
        return {
            group.role: [_diagnostic_member(member) for member in group.members]
            for group in self.roles
        }


def normalize_pipeline_inputs(
    inputs: PipelineInputs,
    *,
    store_identity: StoreIdentity,
    raw_path_role: str | None = None,
) -> FrozenPipelineInputs:
    """Copy input containers and preserve exact sources within the receiving store."""
    if inputs is None:
        return FrozenPipelineInputs()
    if isinstance(inputs, Mapping):
        if raw_path_role is not None and list(inputs) == [raw_path_role]:
            value = inputs[raw_path_role]
            if not isinstance(value, OutputReference):
                if isinstance(value, (str, os.PathLike)):
                    msg = (
                        f"Wrap single file paths in a list: "
                        f"inputs={{{raw_path_role!r}: [path]}}"
                    )
                    raise TypeError(msg)
                values = _sequence(value)
                if not values:
                    return FrozenPipelineInputs(
                        raw_paths=(), raw_path_role=raw_path_role
                    )
                if all(isinstance(v, str) and is_hex_id(v) for v in values):
                    return FrozenPipelineInputs(
                        (
                            FrozenInputRole(
                                raw_path_role,
                                tuple(str(v) for v in values),
                            ),
                        )
                    )
                raw_paths: list[str] = []
                has_raw_path = False
                has_non_raw = False
                for item in values:
                    if isinstance(
                        item, (OutputReference, Artifact, AcceptedArtifact)
                    ) or (isinstance(item, str) and is_hex_id(item)):
                        has_non_raw = True
                    else:
                        path_str = _raw_path_string(item)
                        if path_str is not None:
                            has_raw_path = True
                            raw_paths.append(path_str)
                        else:
                            msg = (
                                f"Role {raw_path_role!r} inputs must be string paths, "
                                "os.PathLike[str] paths, output references, registered "
                                "IDs, or typed artifacts"
                            )
                            raise TypeError(msg)
                if has_raw_path and has_non_raw:
                    msg = (
                        "Role inputs cannot mix raw file paths with output references, "
                        "artifact IDs, or artifacts"
                    )
                    raise TypeError(msg)
                if has_raw_path:
                    return FrozenPipelineInputs(
                        raw_paths=tuple(raw_paths), raw_path_role=raw_path_role
                    )
                return FrozenPipelineInputs(
                    (
                        FrozenInputRole(
                            raw_path_role,
                            tuple(_freeze(item, store_identity) for item in values),
                        ),
                    )
                )
        roles = []
        for role, value in inputs.items():
            if not role:
                msg = "Input roles must be nonempty strings"
                raise TypeError(msg)
            values = (
                (value,) if isinstance(value, OutputReference) else _sequence(value)
            )
            roles.append(
                FrozenInputRole(
                    role, tuple(_freeze(item, store_identity) for item in values)
                )
            )
        return FrozenPipelineInputs(tuple(roles))
    effective_raw_role = raw_path_role or "file"
    values = _sequence(inputs)
    if not values:
        return FrozenPipelineInputs(raw_paths=(), raw_path_role=effective_raw_role)
    converted = [_raw_path_string(value) for value in values]
    if all(path is not None for path in converted):
        return FrozenPipelineInputs(
            raw_paths=tuple(path for path in converted if path is not None),
            raw_path_role=effective_raw_role,
        )
    if not all(isinstance(value, OutputReference) for value in values):
        msg = "Top-level inputs must contain only raw paths or only output references"
        raise TypeError(msg)
    return FrozenPipelineInputs(
        (
            FrozenInputRole(
                "_merged_streams",
                tuple(_freeze(item, store_identity) for item in values),
            ),
        )
    )


def validate_pipeline_input_contract(
    inputs: FrozenPipelineInputs,
    specs: Mapping[str, InputSpec],
    *,
    runtime_defined_inputs: bool,
) -> None:
    """Reject invalid declared roles/types before an empty boundary can skip."""
    if inputs.raw_paths == ():
        return
    roles = {group.role for group in inputs.roles}
    if inputs.raw_paths is not None:
        roles.add(inputs.raw_path_role)
    if not runtime_defined_inputs:
        if (
            roles - specs.keys()
            or {role for role, spec in specs.items() if spec.required} - roles
        ):
            msg = "Pipeline inputs have missing required or undeclared roles"
            raise ValueError(msg)
        if inputs.raw_paths is not None:
            spec = specs.get(inputs.raw_path_role)
            if spec is None or not spec.accepts_type(ArtifactTypes.FILE_REF):
                msg = (
                    f"Raw file paths are not accepted for input role "
                    f"{inputs.raw_path_role!r}"
                )
                raise ValueError(msg)
    for group in inputs.roles:
        spec = specs.get(group.role)
        if spec is None:
            continue
        for member in group.members:
            value = member.artifact if isinstance(member, AcceptedArtifact) else member
            kind = (
                value.artifact_type
                if isinstance(value, (Artifact, OutputReference))
                else None
            )
            if (
                kind is not None
                and kind != ArtifactTypes.ANY
                and not spec.accepts_type(kind)
            ):
                msg = f"Pipeline input role {group.role!r} has an incompatible artifact type"
                raise ValueError(msg)


def complete_pipeline_inputs(
    inputs: FrozenPipelineInputs, specs: Mapping[str, InputSpec]
) -> FrozenPipelineInputs:
    """Capture fixed artifacts only for omitted roles, preserving explicit no-work."""
    if inputs.raw_paths == ():
        return inputs
    present = {group.role for group in inputs.roles}
    if inputs.raw_paths is not None:
        present.add(inputs.raw_path_role)
    roles = list(inputs.roles)
    roles.extend(
        FrozenInputRole(role, artifacts)
        for role, artifacts in capture_input_defaults(specs, present).items()
    )
    return FrozenPipelineInputs(
        tuple(roles), inputs.raw_paths, raw_path_role=inputs.raw_path_role
    )


def resolve_step_inputs(
    inputs: FrozenPipelineInputs,
    *,
    record: StepStartRecord,
    committer: RetainedCommitter,
    storage: StorageConfig,
    check_cancelled: Callable[[], None],
    input_specs: Mapping[str, InputSpec] | None = None,
) -> dict[str, tuple[AcceptedArtifact | Artifact, ...]]:
    """Resolve committed IDs as hydrated artifacts for creator admission."""
    roles, raw_artifacts = _resolve(
        inputs, record, committer, storage, check_cancelled, input_specs
    )
    raw_ids = {
        value
        for values in roles.values()
        for value in values
        if isinstance(value, str) and value not in raw_artifacts
    }
    artifacts: dict[str, Artifact] = dict(raw_artifacts)
    if raw_ids:
        artifacts.update(_load_committed_artifacts(committer, raw_ids))
    result = {
        role: tuple(
            artifacts[value] if isinstance(value, str) else _finalized(value)
            for value in values
        )
        for role, values in roles.items()
    }
    check_cancelled()
    return result


def resolve_stored_inputs(
    inputs: FrozenPipelineInputs,
    *,
    record: StepStartRecord,
    committer: RetainedCommitter,
    storage: StorageConfig,
    check_cancelled: Callable[[], None],
    input_specs: Mapping[str, InputSpec] | None = None,
) -> dict[str, tuple[StoredInput, ...]]:
    """Resolve curator inputs by ID without hydrating their content."""
    roles, raw_artifacts = _resolve(
        inputs,
        record,
        committer,
        storage,
        check_cancelled,
        input_specs,
        recorded=True,
    )
    members = [value for values in roles.values() for value in values]
    id_lookups = {
        value
        for value in members
        if isinstance(value, str) and value not in raw_artifacts
    }
    supplied = [
        value for value in members if not isinstance(value, str | StoredArtifact)
    ]
    types: dict[str, str] = {
        aid: art.artifact_type for aid, art in raw_artifacts.items()
    }
    if id_lookups or supplied:
        view = FixedStoreView(committer, committer.capture_snapshot())
        if id_lookups:
            found = dict(
                view.committed_index()
                .filter(pl.col("artifact_id").is_in(sorted(id_lookups)))
                .select("artifact_id", "artifact_type")
                .collect()
                .iter_rows()
            )
            missing = id_lookups - found.keys()
            if missing:
                msg = f"Input artifact ID(s) not found in store: {sorted(missing)}"
                raise StoreIntegrityError(msg)
            types.update(found)
        if supplied:
            ids = {_artifact_id(value) for value in supplied}
            loaded = _load_committed_artifacts(committer, ids, view=view)
            for value in supplied:
                _require_registered(value, loaded)
    check_cancelled()
    resolved = {
        role: tuple(_stored_input(value, types) for value in values)
        for role, values in roles.items()
    }
    for group in resolved.values():
        for item in group:
            ArtifactTypeDef.get(item.artifact_type)
    return resolved


def capture_stored_associations(
    inputs: Mapping[str, Sequence[StoredInput]],
    recipe: ExecutionRecipe,
    committer: RetainedCommitter,
) -> dict[AssociationQuery, tuple[str, ...]]:
    """Return sorted associated artifact IDs for each curator input query."""
    queries = tuple(
        dict.fromkeys(
            value.association(kind)
            for spec in recipe.inputs
            for kind in spec.with_associated
            for value in inputs.get(spec.role, ())
        )
    )
    found = RetainedReader(committer).associated_many(queries)
    return {
        query: tuple(sorted({item.artifact_id for item in members}))
        for query, members in zip(queries, found, strict=True)
    }


def _stored_input(value: ResolvedMember, types: Mapping[str, str]) -> StoredInput:
    if isinstance(value, str):
        return StoredInput(value, types[value])
    producer = value.reference if isinstance(value, AcceptedArtifact) else None
    if isinstance(value, StoredArtifact):
        return StoredInput(*value.identity, producer)
    artifact = value.artifact if isinstance(value, AcceptedArtifact) else value
    return StoredInput(_artifact_id(value), artifact.artifact_type, producer)


def _artifact_type(value: AcceptedArtifact) -> str:
    if isinstance(value, StoredArtifact):
        return value.identity[1]
    return value.artifact.artifact_type


def _freeze(value: object, store_identity: StoreIdentity) -> FrozenMember:
    if isinstance(value, OutputReference):
        value = OutputReference.model_validate(value)
        if value.source.store != store_identity:
            msg = "Output reference belongs to a different store; import its data explicitly"
            raise ValueError(msg)
        return value
    if isinstance(value, AcceptedArtifact):
        return AcceptedArtifact(
            value.reference.model_copy(deep=True), value.artifact.model_copy(deep=True)
        )
    if isinstance(value, Artifact):
        return value.model_copy(deep=True)
    if isinstance(value, str) and is_hex_id(value):
        return value
    msg = "Role inputs require output references, registered IDs or typed artifacts"
    raise TypeError(msg)


def _sequence(value: object) -> tuple[object, ...]:
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes)):
        msg = "Input values must be ordered sequences or output references"
        raise TypeError(msg)
    return tuple(value)


def _resolve(
    inputs: FrozenPipelineInputs,
    record: StepStartRecord,
    committer: RetainedCommitter,
    storage: StorageConfig,
    check_cancelled: Callable[[], None],
    input_specs: Mapping[str, InputSpec] | None,
    *,
    recorded: bool = False,
) -> tuple[dict[str, tuple[ResolvedMember, ...]], dict[str, FileRefArtifact]]:
    check_cancelled()
    roles: dict[str, tuple[ResolvedMember, ...]] = {}
    raw_artifacts: dict[str, FileRefArtifact] = {}
    if inputs.raw_paths is not None:
        _require_pending(current_step_state(committer, record.step_run_id), record)
        if not inputs.raw_paths:
            return {inputs.raw_path_role: ()}, {}
        registered = register_raw_inputs(
            committer,
            inputs.raw_paths,
            step_run_id=record.step_run_id,
            step_number=record.step_number,
            operation_name=record.step_name,
            storage=storage,
            check_cancelled=check_cancelled,
        )
        check_cancelled()
        roles[inputs.raw_path_role] = tuple(
            item.artifact_id for item in registered.inputs
        )
        raw_artifacts.update(registered.artifacts)
        if not inputs.roles:
            return roles, raw_artifacts
    view = FixedStoreView(committer, committer.capture_snapshot())
    _require_pending(read_step_attempt(view, record.step_run_id).state, record)
    roles.update(
        _resolve_roles(inputs.roles, committer, view, input_specs, recorded=recorded)
    )
    return roles, raw_artifacts


def _require_pending(state: StepState, record: StepStartRecord) -> None:
    if state.status != StepStatus.PENDING or any(
        getattr(state, field) != getattr(record, field)
        for field in ("step_number", "step_name", "operation_class")
    ):
        msg = "Input resolution requires its exact durable pending step"
        raise StoreIntegrityError(msg)


def _resolve_roles(
    groups: tuple[FrozenInputRole, ...],
    committer: RetainedCommitter,
    view: FixedStoreView,
    input_specs: Mapping[str, InputSpec] | None,
    *,
    recorded: bool,
) -> dict[str, tuple[ResolvedMember, ...]]:
    roles: dict[str, tuple[ResolvedMember, ...]] = {}
    outputs: dict[str, StepAttemptOutputs] = {}
    for group in groups:
        members: list[ResolvedMember] = []
        for member in group.members:
            if isinstance(member, OutputReference):
                attempt = member.source.step_run_id
                if attempt not in outputs:
                    outputs[attempt] = read_exact_step_outputs(
                        committer, attempt, view=view, recorded=recorded
                    )
                members.extend(
                    _output_members(
                        member,
                        outputs[attempt],
                        (input_specs or {}).get(group.role),
                    )
                )
            else:
                members.append(member)
        roles[group.role] = tuple(members)
    return roles


def _output_members(
    reference: OutputReference,
    selected: StepAttemptOutputs,
    input_spec: InputSpec | None = None,
) -> tuple[AcceptedArtifact, ...]:
    for group in selected.outputs:
        if group.role == reference.role:
            declared_type = selected.state.output_types.get(group.role)
            if (
                declared_type is not None
                and declared_type != ArtifactTypes.ANY
                and not ArtifactTypes.matches(reference.artifact_type, declared_type)
            ):
                msg = "Output reference type differs from its accepted role"
                raise StoreIntegrityError(msg)
            if (
                input_spec is not None
                and declared_type is not None
                and declared_type != ArtifactTypes.ANY
                and not input_spec.accepts_type(declared_type)
            ):
                msg = "Selected output role has an incompatible artifact type"
                raise ValueError(msg)
            if any(
                not ArtifactTypes.matches(reference.artifact_type, _artifact_type(item))
                for item in group.occurrences
            ):
                msg = "Output reference type differs from its accepted membership"
                raise StoreIntegrityError(msg)
            return group.occurrences
    if selected.state.status not in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
        return ()
    msg = f"Selected source has no output role {reference.role!r}"
    raise ValueError(msg)


def _load_committed_artifacts(
    committer: RetainedCommitter,
    ids: set[str],
    *,
    view: FixedStoreView | None = None,
) -> dict[str, Artifact]:
    if view is None:
        view = FixedStoreView(committer, committer.capture_snapshot())
    store = ArtifactStore(
        committer.delta_root,
        fs=committer.fs,
        storage_options=committer.storage_options,
        files_root=committer.files_root,
        _view=view,
    )
    types = store.provenance.load_type_map(sorted(ids))
    missing = ids - types.keys()
    if missing:
        msg = f"Input artifact ID(s) not found in store: {sorted(missing)}"
        raise StoreIntegrityError(msg)
    by_type: dict[str, list[str]] = {}
    for aid, kind in types.items():
        by_type.setdefault(kind, []).append(aid)
    loaded: dict[str, Artifact] = {}
    for kind, kind_ids in by_type.items():
        hydrated = store.get_artifacts_by_type(kind_ids, kind)
        if set(hydrated) != set(kind_ids):
            msg = "Registered input lacks complete content membership"
            raise StoreIntegrityError(msg)
        loaded.update(hydrated)
    return loaded


def _finalized(value: Artifact | AcceptedArtifact) -> Artifact | AcceptedArtifact:
    artifact = value.artifact if isinstance(value, AcceptedArtifact) else value
    if not artifact.is_finalized:
        msg = "Pipeline artifact inputs must be finalized"
        raise ValueError(msg)
    artifact.to_row()
    return value


def _artifact_id(value: ResolvedMember) -> str:
    if isinstance(value, str):
        return value
    _finalized(value)
    artifact = value.artifact if isinstance(value, AcceptedArtifact) else value
    assert artifact.artifact_id is not None
    return artifact.artifact_id


def _require_registered(
    value: Artifact | AcceptedArtifact, loaded: Mapping[str, Artifact]
) -> None:
    artifact_id = _artifact_id(value)
    artifact = value.artifact if isinstance(value, AcceptedArtifact) else value
    if artifact.to_row() != loaded[artifact_id].to_row():
        msg = "Input artifact differs from its registered content"
        raise StoreIntegrityError(msg)


def _diagnostic_member(member: FrozenMember) -> object:
    if isinstance(member, OutputReference):
        return {
            "step_run_id": member.source.step_run_id,
            "role": member.role,
            "artifact_type": member.artifact_type,
        }
    artifact = member.artifact if isinstance(member, AcceptedArtifact) else member
    return {
        "artifact_id": artifact.artifact_id
        if isinstance(artifact, Artifact)
        else artifact
    }
