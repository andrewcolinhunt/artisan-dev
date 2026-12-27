"""Freeze caller configuration before scheduling private pipeline execution."""

from __future__ import annotations

import json
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TypeGuard, cast

from pydantic import BaseModel

from artisan.composites.base.called_operations import (
    CalledOperation,
    CapturedCalledOperation,
    capture_called_operations,
)
from artisan.composites.base.compiled import CompiledPlan
from artisan.composites.base.compiler import (
    Definition,
    Parameters,
    bind_called_operations,
    compile_definition,
)
from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.composites.base.root_selection import (
    merge_batch_strategy,
    normalize_root_selection,
)
from artisan.composites.base.snapshots import (
    Instance,
    instantiate_parameters,
    parameter_class,
    parameter_snapshot,
)
from artisan.execution.recording.commands import CommandRecorder
from artisan.execution.recording.durable import configuration_recorder
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.base.store_access import store_access
from artisan.operations.curator.declare_lineage import DeclareLineage
from artisan.orchestration.engine.pipeline_inputs import (
    FrozenPipelineInputs,
    complete_pipeline_inputs,
)
from artisan.orchestration.engine.stored_settings import (
    parameter_settings,
    recipe_settings,
    refuse_credentials,
)
from artisan.schemas.enums import CachePolicy, FailurePolicy, GroupByStrategy
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.operation_config.runner_resources import (
    RunnerResources,
    merge_runner_resources,
)
from artisan.schemas.operation_config.tool_spec import ToolSpec


@dataclass(frozen=True)
class CapturedStepRequest:
    """Operation choices, input selectors and execution policies captured at submission."""

    definition: Definition
    inputs: FrozenPipelineInputs
    skip_cache: bool
    cache_policy: CachePolicy
    failure_policy: FailurePolicy
    params_json: str = field(repr=False)
    group_by: GroupByStrategy | None
    batch_patch: BatchStrategy | None
    tool_patch: Mapping[str, object] | None
    resources: RunnerResources
    batch_strategy: BatchStrategy
    recorder: CommandRecorder = field(repr=False)
    called_operations: tuple[CapturedCalledOperation, ...] = ()

    @property
    def is_curator(self) -> bool:
        """Whether one worker takes the complete input streams of this step."""
        return _is_curator(self.definition)

    @property
    def reads_store(self) -> bool:
        """Whether this is a curator that declares no store access and has no recipe."""
        return _reads_store(self.definition)

    def pairs_by_position(self) -> bool:
        """Whether this step declares lineage between the items at equal positions."""
        operation = self.instantiate()
        return (
            isinstance(operation, DeclareLineage)
            and operation.params.pairing == GroupByStrategy.ZIP
        )

    def instantiate(self) -> Instance:
        """Restore only the caller-authorized class and detached parameters."""
        model = parameter_class(self.definition)
        params = (
            model.model_validate_json(self.params_json, extra="forbid", by_name=True)
            if model is not None
            else None
        )
        return instantiate_parameters(self.definition, params)

    def compile(self) -> CompiledPlan:
        """Compile after the controller has persisted its pending owner."""
        instance = self.instantiate()
        plan = compile_definition(
            self.definition,
            params=getattr(instance, "params", None),
            group_by=self.group_by,
            batch_strategy=self.batch_patch,
            tool=self.tool_patch,
            allow_curator=True,
        )
        plan = bind_called_operations(plan, self.called_operations)
        pending = [plan]
        for called in plan.called_operations:
            configuration_recorder(
                called.definition,
                params=json.loads(called.contract.fixed_params_json),
                recorder=self.recorder,
            )
            if called.compiled_plan is not None:
                pending.append(called.compiled_plan)
        while pending:
            current = pending.pop()
            configuration_recorder(current.instantiate(), recorder=self.recorder)
            pending.extend(call.plan for call in current.calls)
        refuse_credentials(recipe_settings(plan.recipe), self.recorder)
        return plan


def freeze_submission(
    definition: Definition,
    *,
    inputs: FrozenPipelineInputs | None = None,
    skip_cache: bool = False,
    cache_policy: CachePolicy = CachePolicy.ALL_SUCCEEDED,
    failure_policy: FailurePolicy = FailurePolicy.CONTINUE,
    params: Parameters = None,
    called_operations: Mapping[str, CalledOperation] | None = None,
    group_by: GroupByStrategy | None = None,
    batch_strategy: BatchStrategy | Mapping[str, object] | None = None,
    tool: ToolSpec | Mapping[str, object] | None = None,
    runner_resources: RunnerResources | Mapping[str, object] | None = None,
) -> CapturedStepRequest:
    """Validate call shape and copy supplied values without compiling or provisioning."""
    candidate = cast(object, definition)
    if not isinstance(candidate, type) or not issubclass(
        candidate, (OperationDefinition, CompositeDefinition)
    ):
        msg = "Pipeline submission requires an operation or composite definition class"
        raise TypeError(msg)
    if not isinstance(cast(object, cache_policy), CachePolicy):
        msg = "cache_policy must be a CachePolicy member or None"
        raise TypeError(msg)
    instance = instantiate_parameters(definition, params)
    batch_patch = _model_patch(batch_strategy, BatchStrategy)
    tool_patch = (
        None
        if tool is None
        else MappingProxyType(
            deepcopy(
                tool.model_dump(exclude_unset=True)
                if isinstance(tool, ToolSpec)
                else dict(tool)
            )
        )
    )
    normalize_root_selection(
        instance, group_by=group_by, batch_strategy=batch_patch, tool=tool_patch
    )
    is_curator = _is_curator(definition)
    if is_curator and called_operations:
        msg = "Curators do not support configured calls"
        raise ValueError(msg)
    captured_calls = capture_called_operations(called_operations)
    params_json = parameter_snapshot(instance, allow_private=_reads_store(definition))
    recorder = configuration_recorder(instance)
    recorder._learn_json(dict(tool_patch) if tool_patch is not None else None)
    if is_curator and (
        group_by is not None
        or {"artifacts_per_unit", "max_artifacts_per_unit"}
        & _patch_values(batch_patch).keys()
    ):
        msg = "Curator inputs are whole streams; scientific batching is not supported"
        raise ValueError(msg)
    if not _reads_store(definition):
        refuse_credentials([parameter_settings(definition.name, params_json)], recorder)
    return CapturedStepRequest(
        definition=definition,
        inputs=complete_pipeline_inputs(
            inputs if inputs is not None else FrozenPipelineInputs(), definition.inputs
        ),
        skip_cache=skip_cache,
        cache_policy=cache_policy,
        failure_policy=failure_policy,
        params_json=params_json,
        group_by=group_by,
        batch_patch=batch_patch,
        tool_patch=tool_patch,
        resources=merge_runner_resources(instance.runner_resources, runner_resources),
        batch_strategy=merge_batch_strategy(instance.batch_strategy, batch_patch),
        recorder=recorder,
        called_operations=captured_calls,
    )


def _is_curator(definition: Definition) -> TypeGuard[type[OperationDefinition]]:
    return issubclass(definition, OperationDefinition) and (
        definition._kind() == "curator"
    )


def _reads_store(definition: Definition) -> bool:
    return _is_curator(definition) and store_access(definition) is None


def _model_patch[M: BaseModel](
    value: M | Mapping[str, object] | None, model: type[M]
) -> M | None:
    if value is None:
        return None
    values = (
        value.model_dump(mode="python", exclude_unset=True)
        if isinstance(value, model)
        else dict(value)
    )
    return model.model_validate(values).model_copy(deep=True)


def _patch_values(value: BaseModel | None) -> dict[str, object]:
    return {} if value is None else value.model_dump(exclude_unset=True)
