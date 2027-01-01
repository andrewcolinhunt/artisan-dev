"""Execute one complete assignment with provider-owned software and command routing."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Protocol

from artisan.composites.base.compiled import CompiledPlan
from artisan.execution.assignment_transport import AdmittedAssignment
from artisan.execution.composition import (
    ExecuteAdapter,
    PlanExecution,
    execute_compiled_plan,
)
from artisan.execution.compute.prepared import freeze_runtime_injections
from artisan.execution.curator_unit import execute_curator_unit
from artisan.execution.exceptions import AssignmentExecutionError
from artisan.execution.executor import Executor
from artisan.execution.external_access import verify_external_access
from artisan.execution.progress import active_progress_file, progress_file_scope
from artisan.execution.recording.delivery_diagnostics import (
    capture_delivery_diagnostics,
)
from artisan.execution.runtime_injections import runtime_injections
from artisan.execution.scientific_failure import assignment_science
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    DeliveryIdentity,
    StagedDelivery,
    SuccessfulDelivery,
)
from artisan.schemas.execution.delivery_diagnostics import (
    DeliveryDiagnostics,
    ExecutionResourcesObservation,
)
from artisan.schemas.execution.external_access import ExternalAccessRecord
from artisan.schemas.execution.gpu import ObservedGPUHost
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.execution.worker_transport import RuntimeCompatibility
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import (
    BoundaryInputAttribution,
    BoundaryProjection,
    FrozenBoundaryContext,
)
from artisan.storage.io.streamed_seal import StreamedResult
from artisan.utils.command_supervisor import CommandOwnershipError, close_command_scope
from artisan.utils.configuration_secrets import sensitive_environment
from artisan.utils.external_tools import redact_values

if TYPE_CHECKING:
    from artisan.storage.core.artifact_store import ArtifactStore


class PreparedAssignmentSoftware(Protocol):
    """Closed provider software and assignment-specific execution preflight."""

    @property
    def software_digest(self) -> str: ...

    @property
    def software_cacheable(self) -> bool: ...

    @property
    def compatibility(self) -> RuntimeCompatibility: ...

    @property
    def application_modules(self) -> tuple[str, ...]: ...

    def verify(self, plan: CompiledPlan) -> None: ...

    def create_adapter(
        self,
        assignment: Assignment,
        *,
        working_root: Path,
        runtime_env: Mapping[str, str],
        public_runtime_env: tuple[str, ...],
    ) -> ExecuteAdapter:
        """Validate provider paths and create routing before scientific execution."""
        ...


@dataclass(frozen=True)
class Assignment:
    """Trusted live scientific inputs paired with controller-frozen admission.

    ``references`` describes the inputs if their content stays in the store. The
    assignment then holds no input artifacts. ``artifact_store`` shows a curator
    the view that was admitted with them.
    """

    attempt: AssignmentAttempt
    plan: CompiledPlan
    inputs: Mapping[str, Sequence[Artifact]]
    frozen_context: FrozenBoundaryContext = field(default_factory=FrozenBoundaryContext)
    context_artifacts: Mapping[OccurrenceAddress, Artifact] = field(
        default_factory=dict
    )
    input_attribution: tuple[BoundaryInputAttribution, ...] = ()
    step_number: int | None = None
    external_access: ExternalAccessRecord | None = None
    references: BoundaryProjection | None = None
    artifact_store: ArtifactStore | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "inputs",
            MappingProxyType(
                {role: tuple(values) for role, values in self.inputs.items()}
            ),
        )
        object.__setattr__(
            self, "context_artifacts", MappingProxyType(dict(self.context_artifacts))
        )
        if self.plan.recipe.digest != self.attempt.recipe_digest:
            msg = "Assignment recipe differs from its admitted attempt"
            raise ValueError(msg)


class RetainedResultSealer(Protocol):
    """Stage retained bytes while files exist, using storage I/O only."""

    def __call__(
        self, successful: SuccessfulDelivery, result: PlanExecution | StreamedResult
    ) -> StagedDelivery:
        """Write staged files and done.json last, returning the staged locator."""
        ...


def execute_assignment(
    assignment: Assignment,
    bindings: PreparedAssignmentSoftware,
    sealer: RetainedResultSealer,
    *,
    working_root: Path,
    runtime_env: Mapping[str, str],
    public_runtime_env: tuple[str, ...] = (),
    preserve_working: bool = False,
    diagnostic_sink: Callable[[DeliveryDiagnostics], None] | None = None,
    diagnostic_storage: StorageConfig | None = None,
) -> StagedDelivery:
    """Enter one fresh delivery, execute science, close commands, then seal.

    Fresh delivery identity owns scratch and staging. The stable assignment ID
    owns consuming input positions, preserving admission snapshots across retry.
    The caller must still observe worker exit and owner closure before success.
    """
    delivery = DeliveryIdentity.new(assignment.attempt)
    runtime_env = freeze_runtime_injections(runtime_env)
    sensitive_values = tuple(
        sensitive_environment(runtime_env, public_runtime_env).values()
    )
    verify_assignment(assignment, bindings)
    verify_external_access(
        assignment.attempt,
        (
            *(artifact for values in assignment.inputs.values() for artifact in values),
            *assignment.context_artifacts.values(),
        ),
        assignment.external_access,
        bindings,
    )
    adapter = bindings.create_adapter(
        assignment,
        working_root=working_root,
        runtime_env=runtime_env,
        public_runtime_env=public_runtime_env,
    )
    raw_host = getattr(adapter, "observed_gpu_host", None)
    gpu_host = raw_host if isinstance(raw_host, ObservedGPUHost) else None
    raw_resources = getattr(adapter, "execution_resources", None)
    execution_resources = (
        raw_resources
        if isinstance(raw_resources, ExecutionResourcesObservation)
        else None
    )
    progress_file = active_progress_file() or (
        working_root / "command-runtime" / "progress.json"
    )
    with (
        capture_delivery_diagnostics(
            delivery,
            diagnostic_sink,
            sensitive_values=sensitive_values,
            storage=diagnostic_storage,
            gpu_host=gpu_host,
            execution_resources=execution_resources,
        ) as diagnostics,
        runtime_injections(runtime_env),
        progress_file_scope(progress_file),
    ):
        callback_router = getattr(adapter, "callback_router", None)
        if callback_router is not None and diagnostics is not None:
            callback_router.diagnostics = diagnostics
        executor = Executor(
            working_root=working_root / delivery.delivery_id,
            preserve_working=preserve_working,
            diagnostics=diagnostics,
        )
        authored_failure: AssignmentExecutionError | None = None
        try:
            with executor:
                try:
                    with assignment_science(sensitive_values=sensitive_values):
                        result = _execute_plan(
                            assignment, executor, adapter, sensitive_values
                        )
                except AssignmentExecutionError as error:
                    authored_failure = AssignmentExecutionError(
                        redact_values(str(error), sensitive_values),
                        phase=error.phase,
                        call_path=error.call_path,
                        error_envelope=error.error_envelope,
                    )
                    try:
                        closed = close_command_scope(error)
                    except CommandOwnershipError:
                        raise CommandOwnershipError() from authored_failure
                    if not closed:
                        raise CommandOwnershipError() from authored_failure
                    raise authored_failure from None
                if not close_command_scope():
                    raise CommandOwnershipError()
                store = assignment.artifact_store
                successful = SuccessfulDelivery(
                    delivery=delivery,
                    computation_complete=True,
                    cleanup_complete=True,
                    read_beyond_inputs=store is not None and store.read_beyond_inputs,
                )
                receipt = StagedDelivery.model_validate(sealer(successful, result))
                if receipt.delivery != delivery:
                    msg = "Sealer returned a receipt for a different delivery"
                    raise ValueError(msg)
                if diagnostics is not None:
                    diagnostics.receipt = receipt
        except AssignmentExecutionError as error:
            if error is not authored_failure:
                msg = "Assignment infrastructure failed outside scientific execution"
                raise RuntimeError(msg) from error
            if not executor.cleanup_complete:
                raise CommandOwnershipError() from error
            raise AssignmentExecutionError(
                str(error),
                phase=error.phase,
                call_path=error.call_path,
                delivery=delivery,
                error_envelope=error.error_envelope,
            ) from None
    return receipt


def _execute_plan(
    assignment: Assignment,
    executor: Executor,
    adapter: ExecuteAdapter,
    sensitive_values: tuple[str, ...],
) -> PlanExecution | StreamedResult:
    if assignment.references is not None:
        assert assignment.step_number is not None
        assert assignment.artifact_store is not None
        return execute_curator_unit(
            assignment.plan,
            assignment.references,
            executor,
            invocation_id=assignment.attempt.assignment.assignment_id,
            step_number=assignment.step_number,
            sensitive_values=sensitive_values,
            artifact_store=assignment.artifact_store,
        )
    return execute_compiled_plan(
        assignment.plan,
        assignment.inputs,
        executor,
        invocation_id=assignment.attempt.assignment.assignment_id,
        execute_adapter=adapter,
        context_artifacts=assignment.context_artifacts,
        frozen_context=assignment.frozen_context,
        input_attribution=assignment.input_attribution,
        expected_input_context_digest=assignment.attempt.input_context_digest,
        step_number=assignment.step_number,
    )


def verify_assignment(
    assignment: Assignment | AdmittedAssignment, bindings: PreparedAssignmentSoftware
) -> None:
    """Check selected science/software at each transport boundary."""
    if assignment.plan.recipe.digest != assignment.attempt.recipe_digest:
        msg = "Assignment recipe differs from its admitted attempt"
        raise ValueError(msg)
    if (
        bindings.software_digest != assignment.attempt.software_digest
        or bindings.software_cacheable != assignment.attempt.software_cacheable
    ):
        msg = "Prepared software differs from the admitted assignment"
        raise ValueError(msg)
    bindings.verify(assignment.plan)
