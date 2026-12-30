"""Prepare provider-neutral diagnostic replay from exact accepted input evidence."""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import partial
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
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import (
    AssignmentIdentity,
    DeliveryIdentity,
)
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
    FailedScientificExecutionSource,
    ScientificExecutionSource,
    read_execution_source,
)
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.admission import (
    CapturedAdmission,
    _validate_input_contract,
    capture_admission,
)
from artisan.storage.io.retained_commit import RetainedCommitter

type Definition = type[OperationDefinition] | type[CompositeDefinition]


@dataclass(frozen=True)
class RetainedReplayPreparation:
    """Frozen diagnostic science; the controller still resolves actual software."""

    identity: AssignmentIdentity
    source: ScientificExecutionSource | FailedScientificExecutionSource
    plan: CompiledPlan
    boundary: BoundaryProjection
    artifacts: Mapping[OccurrenceAddress, Artifact] | None
    runtime_env: Mapping[str, str] = field(repr=False)
    allow_code_change: bool

    @property
    def delivery(self) -> DeliveryIdentity:
        """Return the original successful or closed failed execution identity."""
        if isinstance(self.source, ScientificExecutionSource):
            return self.source.plan.receipt.delivery
        assert self.source.unit.failed_delivery is not None
        return self.source.unit.failed_delivery

    @property
    def admission(self) -> AdmissionReference:
        """Return the required frozen input owner, independently of any result seal."""
        return (
            self.source.plan.admission
            if isinstance(self.source, ScientificExecutionSource)
            else self.source.unit.admission
        )

    def validate_selection(
        self, committer: RetainedCommitter, software_digest: str
    ) -> RetainedReplayDiagnostic:
        """Recheck authority and the actual resolved software before publication."""
        if read_execution_source(committer, self.delivery.delivery_id) != self.source:
            msg = "Replay source changed after preparation"
            raise StoreIntegrityError(msg)
        if isinstance(self.source, ScientificExecutionSource):
            RetainedReader(committer).read(self.source.plan.receipt)
        configuration = read_replay_configuration(
            self.source.plan.receipt
            if isinstance(self.source, ScientificExecutionSource)
            else self.delivery,
            admission=self.admission,
            delta_root=committer.delta_root,
            fs=committer.fs,
        )
        _runtime_replacements(configuration, self.runtime_env)
        if (
            not self.allow_code_change
            and software_digest != self.delivery.attempt.software_digest
        ):
            raise _error(
                ErrorCode.REPLAY_CODE_CHANGED, "Selected replay software changed"
            )
        return RetainedReplayDiagnostic(
            source_delivery=self.delivery,
            source_admission_digest=self.admission.record_digest,
            source_seal_digest=(
                self.source.plan.receipt.seal_digest
                if isinstance(self.source, ScientificExecutionSource)
                else None
            ),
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
    """Revalidate source authority and restore definitions and exact captured inputs.

    Persisted runtime-key evidence is required, including for an empty key set.
    Definitions resolve in order from caller-supplied overrides, active
    operation/composite registries matched by ``(module, qualname)``, and
    dynamic import of the recorded ``module:qualname``. Recipe and software
    equivalence are checked unless ``allow_code_change`` is enabled.
    """
    source = read_execution_source(committer, execution_run_id)
    if not isinstance(
        source, (ScientificExecutionSource, FailedScientificExecutionSource)
    ):
        raise _error(
            ErrorCode.REPLAY_EXECUTION_NOT_FOUND,
            "Replay requires a completed scientific execution source",
        )
    with _capture_source(committer, source) as captured:
        selected = (
            source.plan.receipt
            if isinstance(source, ScientificExecutionSource)
            else source.unit.failed_delivery
        )
        assert selected is not None
        configuration = read_replay_configuration(
            selected,
            admission=captured.reference,
            delta_root=committer.delta_root,
            fs=committer.fs,
        )
        runtime = _runtime_replacements(configuration, runtime_replacements)
        plan = _registered_plan(captured.record.recipe, registered_definitions)
        if not allow_code_change and plan.recipe != captured.record.recipe:
            raise _error(
                ErrorCode.REPLAY_CODE_CHANGED,
                "Replay recipe changed; explicit changed-code replay is required",
            )
        identity = AssignmentIdentity(step_run_id=uuid4().hex, unit_index=0)
        boundary, artifacts = _rebind_inputs(
            captured.record.boundary, captured.artifacts, identity.assignment_id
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


@contextmanager
def _capture_source(
    committer: RetainedCommitter,
    source: ScientificExecutionSource | FailedScientificExecutionSource,
) -> Iterator[CapturedAdmission]:
    if isinstance(source, ScientificExecutionSource):
        reader = RetainedReader(committer)
        reader.read(source.plan.receipt)
        with reader.capture_inputs(source.plan.receipt) as captured:
            yield captured
        return
    with (
        committer._read_snapshot() as read,
        capture_admission(
            source.unit.admission,
            delta_root=committer.delta_root,
            files_root=committer.files_root,
            fs=committer.fs,
            verify_producer=partial(committer._verify_producer, _read=read),
            verify_stored=read.require_stored,
        ) as captured,
    ):
        yield captured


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
    return ArtisanError(
        code, message, error_type="validation", recovery_hint="CHECK_INPUT"
    )
