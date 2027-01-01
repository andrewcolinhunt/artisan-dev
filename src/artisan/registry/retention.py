"""Static composite structure compilation for ``OperationMetadata``."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal

from pydantic import BaseModel, ValidationError

from artisan.composites.base.compiler import compile_definition
from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.composites.base.snapshots import instantiate_parameters
from artisan.operations.base._param_docs import _params_class
from artisan.registry.models import (
    CompositeCallMetadata,
    CompositeStructureMetadata,
    EphemeralOutputMetadata,
)
from artisan.schemas.composites.plan import ExecutionRecipe, RoleBinding

type _LeafKey = tuple[tuple[str, ...], str]


@dataclass(frozen=True)
class _LeafOutput:
    call_path: tuple[str, ...]
    operation: str
    role: str
    artifact_type: str
    required: bool


@dataclass(frozen=True)
class _RecipeAnalysis:
    calls: list[CompositeCallMetadata]
    exports: dict[str, list[str]]
    ephemeral_outputs: list[EphemeralOutputMetadata]


def compile_composite_structure(
    cls: type[CompositeDefinition],
    *,
    params: BaseModel | Mapping[str, object] | None = None,
) -> CompositeStructureMetadata:
    """Compile a composite's static structure for ``OperationMetadata``.

    When ``params`` is ``None`` and ``cls`` requires parameter fields without
    defaults, degrades gracefully to ``status="requires_params"`` listing the
    missing field names instead of raising ``ValidationError``.
    """
    if params is None:
        try:
            instantiate_parameters(cls, None)
        except ValidationError as exc:
            return CompositeStructureMetadata(
                status="requires_params",
                required_params=_missing_required_params(cls, exc),
            )
        plan = compile_definition(cls)
        status: Literal["compiled_defaults", "compiled_params"] = "compiled_defaults"
    else:
        plan = compile_definition(cls, params=params)
        status = "compiled_params"
    analysis = _analyze_composite_recipe(plan.recipe)
    return CompositeStructureMetadata(
        status=status,
        calls=analysis.calls,
        exports=analysis.exports,
        ephemeral_outputs=analysis.ephemeral_outputs,
    )


def _analyze_composite_recipe(recipe: ExecutionRecipe) -> _RecipeAnalysis:
    calls: list[CompositeCallMetadata] = []
    leaf_outputs: list[_LeafOutput] = []
    leaf_consumers: dict[_LeafKey, list[str]] = {}

    def walk(
        current: ExecutionRecipe,
        prefix: tuple[str, ...],
        scope_input_labels: dict[str, list[str]],
        scope_input_producers: dict[str, list[_LeafKey]],
    ) -> dict[str, list[_LeafKey]]:
        call_output_producers: dict[str, dict[str, list[_LeafKey]]] = {}

        def resolve_labels(binding: RoleBinding) -> list[str]:
            if binding.constants is not None:
                return [f"constant:{c.artifact_id}" for c in binding.constants]
            labels: list[str] = []
            for ref in binding.sources:
                if ref.call is None:
                    labels.extend(
                        scope_input_labels.get(ref.role, [f"input:{ref.role}"])
                    )
                else:
                    full_call = ".".join((*prefix, ref.call))
                    labels.append(f"{full_call}.{ref.role}")
            return labels

        def resolve_producers(binding: RoleBinding) -> list[_LeafKey]:
            if binding.constants is not None:
                return []
            producers: list[_LeafKey] = []
            for ref in binding.sources:
                if ref.call is None:
                    producers.extend(scope_input_producers.get(ref.role, []))
                else:
                    producers.extend(
                        call_output_producers.get(ref.call, {}).get(ref.role, [])
                    )
            return producers

        for call in current.calls:
            call_path = (*prefix, call.name)
            input_labels = {b.role: resolve_labels(b) for b in call.inputs}
            input_producers = {b.role: resolve_producers(b) for b in call.inputs}
            assert call.recipe.definition.kind != "curator"
            calls.append(
                CompositeCallMetadata(
                    call_path=list(call_path),
                    operation=call.recipe.definition.name,
                    kind=call.recipe.definition.kind,
                    inputs=input_labels,
                    output_roles=[out.role for out in call.recipe.outputs],
                    params=json.loads(call.recipe.params_json),
                )
            )
            if call.recipe.definition.kind == "creator":
                consumer_label = ".".join(call_path)
                for producer_list in input_producers.values():
                    for key in producer_list:
                        consumers = leaf_consumers.setdefault(key, [])
                        if consumer_label not in consumers:
                            consumers.append(consumer_label)
                for out in call.recipe.outputs:
                    leaf_outputs.append(
                        _LeafOutput(
                            call_path=call_path,
                            operation=call.recipe.definition.name,
                            role=out.role,
                            artifact_type=out.artifact_type,
                            required=out.required,
                        )
                    )
                call_output_producers[call.name] = {
                    out.role: [(call_path, out.role)] for out in call.recipe.outputs
                }
            else:
                call_output_producers[call.name] = walk(
                    call.recipe, call_path, input_labels, input_producers
                )

        return {binding.role: resolve_producers(binding) for binding in current.exports}

    root_input_labels = {inp.role: [f"input:{inp.role}"] for inp in recipe.inputs}
    root_input_producers: dict[str, list[_LeafKey]] = {
        inp.role: [] for inp in recipe.inputs
    }
    exported_producers = walk(recipe, (), root_input_labels, root_input_producers)
    exported_leaf_keys = {
        key for producers in exported_producers.values() for key in producers
    }

    exports = {
        binding.role: [
            f"input:{ref.role}" if ref.call is None else f"{ref.call}.{ref.role}"
            for ref in binding.sources
        ]
        for binding in recipe.exports
    }
    ephemeral_outputs = [
        EphemeralOutputMetadata(
            call_path=list(leaf.call_path),
            operation=leaf.operation,
            role=leaf.role,
            artifact_type=leaf.artifact_type,
            required=leaf.required,
            consumed_by=list(leaf_consumers.get((leaf.call_path, leaf.role), [])),
        )
        for leaf in leaf_outputs
        if (leaf.call_path, leaf.role) not in exported_leaf_keys
    ]
    return _RecipeAnalysis(
        calls=calls,
        exports=exports,
        ephemeral_outputs=ephemeral_outputs,
    )


def _missing_required_params(
    cls: type[CompositeDefinition], exc: ValidationError
) -> list[str]:
    """Extract missing parameter field names from a default-params error."""
    params_cls = _params_class(cls)
    found: list[str] = []
    for err in exc.errors(include_input=False):
        if err.get("type") != "missing":
            continue
        loc = err.get("loc", ())
        if loc == ("params",) and params_cls is not None:
            for field_name, field_info in params_cls.model_fields.items():
                if field_info.is_required():
                    found.append(field_name)
        elif loc and loc[0] == "params" and len(loc) > 1:
            found.append(".".join(str(part) for part in loc[1:]))
        elif loc:
            found.append(".".join(str(part) for part in loc))
    if not found and params_cls is not None:
        found.extend(
            field_name
            for field_name, field_info in params_cls.model_fields.items()
            if field_info.is_required()
        )
    if not found:
        for err in exc.errors(include_input=False):
            loc = err.get("loc", ())
            if loc and loc[0] == "params" and len(loc) > 1:
                found.append(".".join(str(part) for part in loc[1:]))
            elif loc:
                found.append(".".join(str(part) for part in loc))
    return list(dict.fromkeys(found)) or ["params"]


__all__ = [
    "compile_composite_structure",
]
