"""Shared runner-neutral routing classification and payload sealing for callbacks."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass, replace
from functools import partial
from typing import TYPE_CHECKING, Literal

from artisan.composites.base.called_operations import CapturedCalledOperation
from artisan.composites.base.compiled import CompiledPlan
from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.execution.environments.requirements import select_tool_environments
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.composites.plan import CalledOperationContract, ExecutionRecipe
from artisan.schemas.execution.called_operations import (
    InProcessCalledOperation,
    PreparedCalledOperation,
    PreparedCalleePayload,
)
from artisan.schemas.execution.worker_transport import RuntimeCompatibility
from artisan.schemas.operation_config.environment import Environment
from artisan.schemas.operation_config.runner_resources import (
    RunnerResources,
    merge_runner_resources,
)

if TYPE_CHECKING:
    from artisan.execution.local_assignment import PreparedLocalBindings

type Definition = type[OperationDefinition] | type[CompositeDefinition]


@dataclass(frozen=True)
class ClassifiedCalledOperation:
    """Static routing decision for one configured callback entry."""

    captured: CapturedCalledOperation
    route: Literal["in_process", "isolated"]
    tool_environments: tuple[Environment, ...]
    callee_resources: RunnerResources


def _declared_environments(item: CapturedCalledOperation) -> tuple[Environment, ...]:
    if item.compiled_plan is not None:
        return tuple(
            dict.fromkeys(
                selection.declaration
                for selection in select_tool_environments(item.compiled_plan)
                if selection.declaration is not None
            )
        )
    return (item.environment,) if item.environment is not None else ()


def _foreign_environments(
    item: CapturedCalledOperation,
    worker_environment: Environment | None,
) -> tuple[Environment, ...]:
    declared = _declared_environments(item)
    return tuple(dict.fromkeys(env for env in declared if env != worker_environment))


def classify_captured_operations(
    captured: Sequence[CapturedCalledOperation],
    worker_environment: Environment | None,
    *,
    parent_resources: RunnerResources,
) -> tuple[ClassifiedCalledOperation, ...]:
    """Classify captured callbacks strictly against the parent worker environment.

    A callee routes ``in_process`` if and only if every declared command
    environment in that callee is ``None`` or equals ``worker_environment``.
    Any callee with at least one foreign command environment routes ``isolated``.
    """
    classified: list[ClassifiedCalledOperation] = []
    for item in captured:
        foreign = _foreign_environments(item, worker_environment)
        route: Literal["in_process", "isolated"] = (
            "in_process" if not foreign else "isolated"
        )
        callee_resources = merge_runner_resources(
            item.default_resources, item.runner_resources
        )
        if route == "in_process":
            if item.runner_resources is not None:
                msg = (
                    f"In-process called operation {item.contract.key!r} runs inside the "
                    "parent worker and does not accept runner_resources overrides"
                )
                raise ValueError(msg)
            if callee_resources.gpus > parent_resources.gpus:
                msg = (
                    f"In-process called operation {item.contract.key!r} requires more GPUs "
                    f"({callee_resources.gpus}) than the parent step ({parent_resources.gpus}); "
                    "declare its own environment or allocate parent GPUs"
                )
                raise ValueError(msg)
        classified.append(
            ClassifiedCalledOperation(
                captured=item,
                route=route,
                tool_environments=foreign,
                callee_resources=callee_resources,
            )
        )
    return tuple(classified)


def classify_called_operations(
    plan: CompiledPlan,
    worker_environment: Environment | None,
    *,
    parent_resources: RunnerResources,
) -> tuple[ClassifiedCalledOperation, ...]:
    """Classify each configured callback strictly against the parent worker environment."""
    return classify_captured_operations(
        plan.called_operations,
        worker_environment,
        parent_resources=parent_resources,
    )


def _iter_plan_definitions(plan: CompiledPlan) -> Iterator[Definition]:
    yield plan.definition
    for call in plan.calls:
        yield from _iter_plan_definitions(call.plan)


def callee_definitions(item: CapturedCalledOperation) -> tuple[Definition, ...]:
    """Return every live definition owned by one captured callback entry."""
    if item.compiled_plan is not None:
        return tuple(_iter_plan_definitions(item.compiled_plan))
    return (item.definition,)


def in_process_called_definitions(
    plan: CompiledPlan,
    worker_environment: Environment | None,
) -> tuple[Definition, ...]:
    """Return only live definitions for callbacks that execute in the parent worker."""
    definitions: list[Definition] = []
    for item in plan.called_operations:
        if not _foreign_environments(item, worker_environment):
            definitions.extend(callee_definitions(item))
    return tuple(definitions)


def _recipe_has_commands(recipe: ExecutionRecipe) -> bool:
    if recipe.definition.kind == "creator":
        return recipe.execution.mode != "native"
    return any(_recipe_has_commands(call.recipe) for call in recipe.calls)


def contract_has_commands(contract: CalledOperationContract) -> bool:
    """Report whether a creator or composite callback can launch subprocesses."""
    if contract.composite_recipe is not None:
        return _recipe_has_commands(contract.composite_recipe)
    return contract.execution.mode != "native"


def _unpack_callee_target(
    captured: CapturedCalledOperation,
    bindings: PreparedLocalBindings,
) -> tuple[CapturedCalledOperation, PreparedLocalBindings]:
    """Return the controller-authorized callee target and its prepared bindings."""
    return captured, bindings


def seal_callee_payload(
    captured: CapturedCalledOperation,
    bindings: PreparedLocalBindings,
    *,
    compatibility: RuntimeCompatibility,
    application_modules: tuple[str, ...] = (),
) -> PreparedCalleePayload:
    """Seal an isolated or remote callee target and bindings with worker bootstrap."""
    from artisan.execution.runtime_compatibility import overlay_package_versions
    from artisan.execution.worker_bootstrap import serialize_worker_call

    prepared = serialize_worker_call(
        partial(_unpack_callee_target, captured, bindings),
        compatibility=compatibility,
        application_modules=application_modules,
        overlay_packages=overlay_package_versions(bindings.worker),
    )
    return PreparedCalleePayload(header=prepared.header, payload=prepared.payload)


def strip_isolated_called_operations(
    plan: CompiledPlan,
    prepared: Sequence[PreparedCalledOperation],
) -> CompiledPlan:
    """Retain only live in-process callees before serializing a parent worker plan."""
    if not plan.called_operations:
        return plan
    in_process_keys = {
        item.contract.key
        for item in prepared
        if isinstance(item, InProcessCalledOperation)
    }
    kept = tuple(
        item for item in plan.called_operations if item.contract.key in in_process_keys
    )
    if len(kept) == len(plan.called_operations):
        return plan
    return replace(plan, called_operations=kept)
