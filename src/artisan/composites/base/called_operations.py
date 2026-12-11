"""Capture configuration-selected creator and composite calls before execution."""

from __future__ import annotations

import json
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, cast

from pydantic import BaseModel
from pydantic_core import to_jsonable_python

from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.composites.base.snapshots import (
    _creator_execution_contract,
    input_contracts,
    output_contracts,
    parameter_class,
)
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.composites.plan import (
    CalledOperationContract,
    ConstantArtifact,
    DefinitionIdentity,
    InvocationPolicy,
    RoleBinding,
)
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.operation_config.environment import Environment
from artisan.schemas.operation_config.runner_resources import (
    RunnerResources,
    merge_runner_resources,
)
from artisan.schemas.operation_config.tool_spec import ToolSpec
from artisan.schemas.specs.input_defaults import capture_input_defaults
from artisan.utils.hashing import canonical_json_bytes

if TYPE_CHECKING:
    from artisan.composites.base.compiled import CompiledPlan

type Definition = type[OperationDefinition] | type[CompositeDefinition]


@dataclass(frozen=True)
class CalledOperation:
    """Select a creator operation or static composite and fixed settings.

    Args:
        definition: Trusted imported creator OperationDefinition or
            CompositeDefinition class.
        params: Fixed parameter fields. For creators, omitted fields may be
            supplied per request; request parameters cannot override fixed
            fields. For composites, all required parameters must be bound here
            because composite structure is compiled statically at capture time.
        runner_resources: Optional placement resource overrides merged onto the
            callee's defaults. Valid only for isolated or remote callees.
    """

    definition: Definition
    params: Mapping[str, object] | BaseModel | None = None
    runner_resources: RunnerResources | Mapping[str, object] | None = None


@dataclass(frozen=True)
class CapturedCalledOperation:
    """Live code paired with a detached configuration and command declaration."""

    definition: Definition
    contract: CalledOperationContract
    environment: Environment | None
    compiled_plan: CompiledPlan | None = None
    default_resources: RunnerResources = field(default_factory=RunnerResources)
    runner_resources: RunnerResources | None = None


def capture_called_operations(
    selections: Mapping[str, CalledOperation] | None,
) -> tuple[CapturedCalledOperation, ...]:
    """Freeze selections without instantiating incomplete creator parameter models."""
    return tuple(
        _capture(key, item) for key, item in sorted((selections or {}).items())
    )


def _default(definition: type[OperationDefinition], name: str) -> object:
    field_info = definition.model_fields[name]
    if field_info.is_required() or field_info.default_factory is not None:
        msg = f"Configured calls require a concrete {name} declaration"
        raise ValueError(msg)
    return field_info.default


def _default_runner_resources(definition: type[OperationDefinition]) -> RunnerResources:
    field_info = definition.model_fields["runner_resources"]
    if field_info.default_factory is not None:
        raw = field_info.default_factory()
    elif not field_info.is_required():
        raw = field_info.default
    else:
        msg = "Configured calls require a concrete runner_resources declaration"
        raise ValueError(msg)
    if isinstance(raw, RunnerResources):
        return RunnerResources.model_validate(deepcopy(raw.model_dump()))
    return RunnerResources.model_validate(deepcopy(raw))


def _freeze_runner_resources(
    default_resources: RunnerResources,
    override: RunnerResources | Mapping[str, object] | None,
) -> RunnerResources | None:
    if override is None:
        return None
    if isinstance(override, RunnerResources):
        patch = deepcopy(override.model_dump(exclude_unset=True))
    elif isinstance(override, Mapping):
        patch = deepcopy(dict(override))
    else:
        msg = "CalledOperation.runner_resources must be RunnerResources, a mapping, or None"
        raise TypeError(msg)
    # Validate merged resources eagerly so invalid fields fail at capture time.
    merge_runner_resources(default_resources, patch)
    return RunnerResources.model_validate(patch)


def _capture(key: str, item: object) -> CapturedCalledOperation:
    if not isinstance(item, CalledOperation):
        msg = "Configured selections must contain CalledOperation values"
        raise TypeError(msg)
    definition: object = item.definition
    if not isinstance(definition, type) or not issubclass(
        definition, (OperationDefinition, CompositeDefinition)
    ):
        msg = "Configured calls require creator operation or composite classes"
        raise TypeError(msg)
    if issubclass(definition, CompositeDefinition):
        return _capture_composite(key, definition, item)
    return _capture_creator(key, definition, item)


def _capture_creator(
    key: str,
    definition: type[OperationDefinition],
    item: CalledOperation,
) -> CapturedCalledOperation:
    if definition._kind() != "creator" or definition.runtime_defined_inputs:
        msg = "Configured calls require statically declared creator inputs"
        raise ValueError(msg)
    if definition.calls_operations:
        msg = (
            f"Nested callbacks are forbidden: called operation {definition.name!r} "
            "declares calls_operations=True"
        )
        raise ValueError(msg)
    tool = cast(ToolSpec | None, _default(definition, "tool"))
    environment = cast(Environment | None, _default(definition, "environment"))
    execution = _creator_execution_contract(
        run_function_as_command=definition.run_function_as_command,
        is_command=definition.declares_command_execute,
        tool=tool,
    )
    if execution.mode == "native" and environment is not None:
        msg = "Native operations use their caller's Python environment"
        raise ValueError(msg)
    fixed, defaults, schema = _parameters(definition, item.params)
    batch = cast(BatchStrategy, _default(definition, "batch_strategy"))
    default_resources = _default_runner_resources(definition)
    frozen_resources = _freeze_runner_resources(
        default_resources, item.runner_resources
    )
    contract = CalledOperationContract(
        key=key,
        definition=DefinitionIdentity(
            kind="creator",
            name=definition.name,
            version=definition.version,
            module=definition.__module__,
            qualname=definition.__qualname__,
        ),
        execution=execution,
        inputs=input_contracts(definition),
        outputs=output_contracts(definition),
        policy=InvocationPolicy(
            group_by=cast(GroupByStrategy | None, _default(definition, "group_by")),
            independent_input_streams=definition.independent_input_streams,
            per_artifact_dispatch=definition.per_artifact_dispatch,
            artifacts_per_unit=batch.artifacts_per_unit,
            max_artifacts_per_unit=batch.max_artifacts_per_unit,
            shared_input_roles=definition.shared_input_roles,
        ),
        default_inputs=tuple(
            RoleBinding(
                role=role,
                sources=(),
                constants=tuple(
                    ConstantArtifact(
                        artifact_id=cast(str, artifact.artifact_id),
                        artifact_type=artifact.artifact_type,
                    )
                    for artifact in artifacts
                ),
            )
            for role, artifacts in sorted(
                capture_input_defaults(definition.inputs, ()).items()
            )
        ),
        fixed_params_json=_json(fixed),
        defaults_json=_json(defaults),
        parameter_schema_json=_json(schema),
        cacheable=definition.cacheable,
    )
    return CapturedCalledOperation(
        definition=definition,
        contract=contract,
        environment=environment,
        compiled_plan=None,
        default_resources=default_resources,
        runner_resources=frozen_resources,
    )


def _reject_nested_callbacks(plan: CompiledPlan) -> None:
    if (
        issubclass(plan.definition, OperationDefinition)
        and plan.definition.calls_operations
    ):
        msg = (
            f"Nested callbacks are forbidden: composite child {plan.definition.name!r} "
            "declares calls_operations=True"
        )
        raise ValueError(msg)
    if plan.called_operations or plan.recipe.called_operations:
        msg = "Nested called_operations inside a composite callback are forbidden"
        raise ValueError(msg)
    for call in plan.calls:
        _reject_nested_callbacks(call.plan)


def _capture_composite(
    key: str,
    definition: type[CompositeDefinition],
    item: CalledOperation,
) -> CapturedCalledOperation:
    from artisan.composites.base.compiler import compile_definition

    compiled = compile_definition(definition, params=item.params)
    _reject_nested_callbacks(compiled)
    instance = compiled.instantiate()
    default_resources = RunnerResources.model_validate(
        deepcopy(instance.runner_resources.model_dump())
    )
    frozen_resources = _freeze_runner_resources(
        default_resources, item.runner_resources
    )
    model = parameter_class(definition)
    schema = model.model_json_schema() if model is not None else {}
    contract = CalledOperationContract(
        key=key,
        definition=compiled.recipe.definition,
        execution=compiled.recipe.execution,
        inputs=compiled.recipe.inputs,
        outputs=compiled.recipe.outputs,
        policy=compiled.recipe.policy,
        default_inputs=tuple(
            RoleBinding(
                role=role,
                sources=(),
                constants=tuple(
                    ConstantArtifact(
                        artifact_id=cast(str, artifact.artifact_id),
                        artifact_type=artifact.artifact_type,
                    )
                    for artifact in artifacts
                ),
            )
            for role, artifacts in sorted(
                capture_input_defaults(definition.inputs, ()).items()
            )
        ),
        fixed_params_json=compiled.recipe.params_json,
        defaults_json="{}",
        parameter_schema_json=_json(schema),
        composite_recipe=compiled.recipe,
        cacheable=compiled.recipe.cacheable,
    )
    return CapturedCalledOperation(
        definition=definition,
        contract=contract,
        environment=None,
        compiled_plan=compiled,
        default_resources=default_resources,
        runner_resources=frozen_resources,
    )


def _json(value: object) -> str:
    return canonical_json_bytes(to_jsonable_python(value)).decode()


def _parameters(
    definition: type[OperationDefinition],
    params: Mapping[str, object] | BaseModel | None,
) -> tuple[dict[str, object], dict[str, object], dict[str, object]]:
    model = parameter_class(definition)
    if isinstance(params, BaseModel):
        if type(params) is not model:
            msg = "Fixed settings must use the selected operation's Params"
            raise TypeError(msg)
        fixed = params.model_dump(mode="json", by_alias=False)
    else:
        fixed = dict(params or {})
    if model is None:
        if fixed:
            msg = "Selected operation declares no Params"
            raise ValueError(msg)
        return {}, {}, {}
    if fixed.keys() - model.model_fields.keys():
        msg = "Fixed settings contain unknown parameter fields"
        raise ValueError(msg)
    defaults = {}
    for name, field_info in model.model_fields.items():
        if name in fixed or field_info.is_required():
            continue
        if field_info.default_factory is not None:
            msg = f"Supply an explicit fixed value for factory parameter {name!r}"
            raise ValueError(msg)
        defaults[name] = field_info.default
    return fixed, defaults, model.model_json_schema()


def request_parameters(
    captured: CapturedCalledOperation,
    params: Mapping[str, object] | BaseModel | None,
) -> dict[str, object]:
    """Combine request values with frozen defaults, preserving fixed settings."""
    if captured.contract.definition.kind == "composite":
        values = (
            params.model_dump(mode="python", exclude_unset=True, by_alias=False)
            if isinstance(params, BaseModel)
            else dict(params or {})
        )
        if values:
            msg = "Composite callbacks are statically compiled and reject request parameters"
            raise ValueError(msg)
        return json.loads(captured.contract.fixed_params_json)
    values = (
        params.model_dump(mode="python", exclude_unset=True, by_alias=False)
        if isinstance(params, BaseModel)
        else dict(params or {})
    )
    fixed = json.loads(captured.contract.fixed_params_json)
    if values.keys() & fixed.keys():
        msg = "Request parameters cannot override configured fixed settings"
        raise ValueError(msg)
    return {**json.loads(captured.contract.defaults_json), **fixed, **values}
