"""Prepare provider-neutral diagnostic replay from flat store tables."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from uuid import uuid4

from artisan.composites.base.called_operations import CalledOperation
from artisan.composites.base.compiled import CompiledPlan
from artisan.composites.base.compiler import compile_captured_definition
from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.errors import ArtisanError, ErrorCode, StoreIntegrityError
from artisan.execution.compute.prepared import freeze_runtime_injections
from artisan.execution.recording.retained_replay import read_replay_configuration
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.execution.assignment import AssignmentIdentity
from artisan.schemas.execution.retained_replay import (
    RetainedReplayConfiguration,
    RetainedReplayDiagnostic,
)
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import (
    BoundaryInputAttribution,
    BoundaryProjection,
    FrozenAssociation,
    FrozenBoundaryContext,
    FrozenConstant,
    FrozenReferences,
    ProjectedOccurrence,
    RoleOccurrences,
)
from artisan.storage.core.execution_source import (
    UnitExecutionSource,
    read_execution_source,
    reconstruct_unit_input_boundary,
)
from artisan.storage.core.stored_content import read_stored_content
from artisan.storage.io.admission import _validate_input_contract
from artisan.storage.io.retained_commit import RetainedCommitter

type Definition = type[OperationDefinition] | type[CompositeDefinition]


@dataclass(frozen=True)
class RetainedReplayPreparation:
    """Frozen diagnostic science; the controller still resolves actual software."""

    identity: AssignmentIdentity
    source: UnitExecutionSource
    plan: CompiledPlan
    boundary: BoundaryProjection
    artifacts: Mapping[OccurrenceAddress, Artifact] | None
    runtime_env: Mapping[str, str] = field(repr=False)
    allow_code_change: bool

    @property
    def source_unit_id(self) -> str:
        """Return the original executed unit_id being replayed."""
        return self.source.unit_id

    def validate_selection(
        self, committer: RetainedCommitter, software_digest: str
    ) -> RetainedReplayDiagnostic:
        """Recheck source unit and resolved software before execution."""
        if read_execution_source(committer, self.source.unit_id) != self.source:
            msg = "Replay source changed after preparation"
            raise StoreIntegrityError(msg)
        configuration = read_replay_configuration(
            self.source.unit_id,
            delta_root=committer.delta_root,
            fs=committer.fs,
        )
        _runtime_replacements(configuration, self.runtime_env)
        if (
            not self.allow_code_change
            and software_digest != self.source.software_digest
        ):
            raise _error(
                ErrorCode.REPLAY_CODE_CHANGED, "Selected replay software changed"
            )
        return RetainedReplayDiagnostic(
            source_unit_id=self.source.unit_id,
            source_recipe_digest=self.source.recipe.digest,
            source_software_digest=self.source.software_digest,
            selected_recipe_digest=self.plan.recipe.digest,
            selected_software_digest=software_digest,
            allow_code_change=self.allow_code_change,
        )


def prepare_retained_replay(
    committer: RetainedCommitter,
    execution_run_id: str,
    *,
    registered_definitions: Mapping[tuple[str, str], Definition] = MappingProxyType({}),
    runtime_replacements: Mapping[str, str],
    allow_code_change: bool = False,
) -> RetainedReplayPreparation:
    """Resolve an execution_run_id and reconstruct its exact inputs from flat store tables."""
    source = read_execution_source(committer, execution_run_id)
    if source is None:
        raise _error(
            ErrorCode.REPLAY_EXECUTION_NOT_FOUND,
            "Replay requires a completed or failed execution source",
        )
    configuration = read_replay_configuration(
        source.unit_id,
        delta_root=committer.delta_root,
        fs=committer.fs,
    )
    runtime = _runtime_replacements(configuration, runtime_replacements)
    plan = _registered_plan(source.recipe, registered_definitions)
    if not allow_code_change and plan.recipe != source.recipe:
        raise _error(
            ErrorCode.REPLAY_CODE_CHANGED,
            "Replay recipe changed; explicit changed-code replay is required",
        )

    orig_boundary = reconstruct_unit_input_boundary(committer, source)
    orig_artifacts: Mapping[OccurrenceAddress, Artifact] | None
    if source.recipe.definition.kind == "curator":
        orig_artifacts = None
    else:
        types_by_id = {
            occ.artifact_id: occ.artifact_type for occ in orig_boundary.occurrences
        }
        loaded = read_stored_content(types_by_id, committer, include_raw_inputs=True)
        missing = set(types_by_id) - set(loaded)
        if missing:
            msg = f"Stored input content missing for replay: {sorted(missing)}"
            raise StoreIntegrityError(msg)
        orig_artifacts = {
            occ.address: loaded[occ.artifact_id] for occ in orig_boundary.occurrences
        }

    identity = AssignmentIdentity(step_run_id=uuid4().hex, unit_index=0)
    boundary, artifacts = _rebind_inputs(
        orig_boundary, orig_artifacts, identity.assignment_id
    )
    _validate_input_contract(plan.recipe, boundary)
    return RetainedReplayPreparation(
        identity,
        source,
        plan,
        boundary,
        artifacts,
        runtime,
        allow_code_change,
    )


def _runtime_replacements(
    configuration: RetainedReplayConfiguration,
    replacements: Mapping[str, str],
) -> Mapping[str, str]:
    if configuration.status == "unavailable":
        raise _error(
            ErrorCode.REPLAY_EVIDENCE_UNAVAILABLE,
            "Replay runtime configuration is unavailable",
        )
    if set(replacements) != set(configuration.required_runtime_keys):
        raise _error(
            ErrorCode.REPLAY_REPLACEMENT_REQUIRED,
            "Supply exactly the captured runtime replacement keys",
        )
    return freeze_runtime_injections(replacements)


def _registered_plan(
    recipe: ExecutionRecipe,
    registered: Mapping[tuple[str, str], Definition] = MappingProxyType({}),
) -> CompiledPlan:
    definition = _resolve_replay_definition(
        recipe.definition.module,
        recipe.definition.qualname,
        registered,
        name=recipe.definition.name,
    )
    configured = {
        call.key: CalledOperation(
            _resolve_replay_definition(
                call.definition.module,
                call.definition.qualname,
                registered,
                name=call.definition.name,
            ),
            json.loads(call.fixed_params_json),
        )
        for call in recipe.called_operations
    }
    plan = compile_captured_definition(definition, recipe, called_operations=configured)
    _verify_plan_definitions(plan, registered)
    return plan


def _verify_plan_definitions(
    plan: CompiledPlan,
    registered: Mapping[tuple[str, str], Definition],
) -> None:
    """Recursively resolve and match nested calls and configured operations."""
    pending = [plan]
    while pending:
        current = pending.pop()
        for call in current.calls:
            child = call.plan
            resolved = _resolve_replay_definition(
                child.definition.__module__,
                child.definition.__qualname__,
                registered,
                name=child.definition.name,
            )
            if resolved is not child.definition:
                raise _error(
                    ErrorCode.REPLAY_DEPENDENCY_UNAVAILABLE,
                    "Replay nested definition differs from resolved definition",
                )
            pending.append(child)
        for called in current.called_operations:
            resolved = _resolve_replay_definition(
                called.definition.__module__,
                called.definition.__qualname__,
                registered,
                name=called.definition.name,
            )
            if resolved is not called.definition:
                raise _error(
                    ErrorCode.REPLAY_DEPENDENCY_UNAVAILABLE,
                    "Replay configured definition differs from resolved definition",
                )
            if called.compiled_plan is not None:
                pending.append(called.compiled_plan)


def _resolve_replay_definition(
    module: str,
    qualname: str,
    registered: Mapping[tuple[str, str], Definition],
    *,
    name: str | None = None,
) -> Definition:
    """Resolve a definition from overrides, active registries, or dynamic import."""
    key = (module, qualname)
    if key in registered:
        target: object = registered[key]
        if not isinstance(target, type) or not issubclass(
            target, (OperationDefinition, CompositeDefinition)
        ):
            raise _error(
                ErrorCode.REPLAY_DEPENDENCY_UNAVAILABLE,
                f"Replay definition {module}:{qualname} is not an operation or composite class",
            )
        return target
    matched = _lookup_active_registry(key, name=name)
    if matched is not None:
        return matched
    from artisan.registry.resolve import resolve_definition

    try:
        return resolve_definition(f"{module}:{qualname}")
    except (ImportError, AttributeError, TypeError, ValueError) as exc:
        raise _error(
            ErrorCode.REPLAY_DEPENDENCY_UNAVAILABLE,
            f"Replay definition {module}:{qualname} could not be resolved: {exc}",
        ) from exc


def _lookup_active_registry(
    key: tuple[str, str], *, name: str | None = None
) -> Definition | None:
    """Match ``(module, qualname)`` against active operation/composite registries."""
    candidates: tuple[Definition, ...] = (
        *OperationDefinition.get_all().values(),
        *CompositeDefinition.get_all().values(),
    )
    matches = [cls for cls in candidates if (cls.__module__, cls.__qualname__) == key]
    if len(matches) == 1:
        return matches[0]
    if len(matches) > 1 and name is not None:
        named = [cls for cls in matches if cls.name == name]
        if len(named) == 1:
            return named[0]
    return None


def _rebind_inputs(
    boundary: BoundaryProjection,
    artifacts: Mapping[OccurrenceAddress, Artifact] | None,
    invocation_id: str,
) -> tuple[BoundaryProjection, Mapping[OccurrenceAddress, Artifact] | None]:
    addresses: dict[OccurrenceAddress, OccurrenceAddress] = {}
    roles = []
    for group in boundary.boundary_inputs:
        members = []
        for index, original in enumerate(group.occurrences):
            if original in addresses:
                raise _error(
                    ErrorCode.REPLAY_CONFIGURATION_INVALID,
                    "Replay boundary repeats a consuming slot",
                )
            address = OccurrenceAddress(
                invocation_id=invocation_id, role=group.role, index=index
            )
            addresses[original] = address
            members.append(address)
        roles.append(RoleOccurrences(role=group.role, occurrences=tuple(members)))
    for item in boundary.occurrences:
        if item.address not in addresses:
            addresses[item.address] = OccurrenceAddress(
                invocation_id=f"{invocation_id}/context",
                role="captured",
                index=len(addresses),
            )
    context = FrozenBoundaryContext(
        constants=tuple(
            FrozenConstant(
                call_path=item.call_path,
                role=item.role,
                occurrences=tuple(addresses[address] for address in item.occurrences),
            )
            for item in boundary.frozen_context.constants
        ),
        associations=tuple(
            FrozenAssociation(
                primary=addresses[item.primary],
                artifact_type=item.artifact_type,
                members=tuple(addresses[member] for member in item.members),
            )
            for item in boundary.frozen_context.associations
        ),
        references=tuple(
            FrozenReferences(
                source=addresses[item.source],
                members=tuple(addresses[member] for member in item.members),
                direct_parents=tuple(
                    addresses[parent] for parent in item.direct_parents
                ),
            )
            for item in boundary.frozen_context.references
        ),
    )
    rebound = BoundaryProjection(
        boundary_inputs=tuple(roles),
        occurrences=tuple(
            ProjectedOccurrence(
                address=addresses[item.address],
                artifact_id=item.artifact_id,
                artifact_type=item.artifact_type,
            )
            for item in boundary.occurrences
        ),
        input_attribution=tuple(
            BoundaryInputAttribution(
                boundary=addresses[item.boundary], producer=item.producer
            )
            for item in boundary.input_attribution
        ),
        frozen_context=context,
        exports=(),
        support=(),
        parents=(),
        associations=(),
        references=(),
    )
    if artifacts is None:
        return rebound, None
    return rebound, MappingProxyType(
        {addresses[address]: artifact for address, artifact in artifacts.items()}
    )


def _error(code: str, message: str) -> ArtisanError:
    return ArtisanError(code, message, error_type="validation")
