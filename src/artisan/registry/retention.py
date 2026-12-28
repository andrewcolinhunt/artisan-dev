"""Static, zero-worker pre-execution retention introspection.

Inspects persisted outer outputs, semantic-reference support policies,
ephemeral composite intermediates, configured callback outputs, and diagnostic
exclusion boundaries purely from imported definitions and static compilation
(``compile_definition``), without opening a Delta store or launching workers.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel, Field, ValidationError

from artisan.composites.base.compiler import compile_definition
from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.composites.base.snapshots import instantiate_parameters
from artisan.operations.base._param_docs import _params_class
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.registry.api import _lookup_definition
from artisan.registry.models import (
    CompositeCallMetadata,
    CompositeStructureMetadata,
    DefinitionKind,
    EphemeralOutputMetadata,
)
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.composites.plan import ExecutionRecipe, RoleBinding

if TYPE_CHECKING:
    from artisan.composites.base.called_operations import CalledOperation

SupportPolicy = Literal["none", "reference_policy", "runtime_any"]

_DIAGNOSTICS_CONTENTS: tuple[str, ...] = (
    "timings",
    "command_recording",
    "tool_output",
    "gpu_and_resource_observations",
    "failure_logs",
    "replay_snapshots",
)

_CONFIGURED_CALLBACK_NOTE = (
    "Configured callback outputs are ephemeral at this step boundary unless "
    "re-emitted on this operation's declared outputs."
)
_RUNTIME_CALLBACK_NOTE = (
    "This operation invokes runtime callback operations; callback outputs are "
    "ephemeral unless re-emitted on this operation's declared outputs."
)


class PersistedOutputRetention(BaseModel):
    """One declared outer output role and its persistence behavior.

    Attributes:
        role: Declared output role name on the outer operation or composite.
        artifact_type: Artifact type declared for this role.
        required: Whether the output role must emit at least one artifact.
        support_policy: Whether emitted artifacts of this type can auto-retain
            referenced support artifacts via ``ArtifactTypeDef.reference_policy()``.
        derives_from: Declared lineage parent namespaces for creators/curators,
            or ``None`` for composites and passthrough curators.
        optional_parent_roles: Declared parent roles that may be absent.
        bound_sources: Composite export bindings (``<call>.<role>`` or
            ``input:<role>``), or ``None`` for non-composites.
        emitted_under_params: False when a composite binds an optional outer
            role to an explicit empty stream (``[]``) under the compiled params.
    """

    role: str
    artifact_type: str
    required: bool
    support_policy: SupportPolicy
    derives_from: dict[str, list[str]] | None = None
    optional_parent_roles: list[str] = []
    bound_sources: list[str] | None = None
    emitted_under_params: bool = True


class EphemeralCompositeOutputRetention(BaseModel):
    """One unexported internal leaf output inside a compiled composite.

    Attributes:
        call_path: Nested call-name path of the producing leaf creator.
        operation: Registered name of the producing leaf creator.
        role: Unexported output role on that leaf creator.
        artifact_type: Artifact type emitted on that role.
        required: Whether the child output role is required.
        consumed_by: Downstream leaf call paths reading this role, or ``[]``.
        eligible_as_referenced_support: True when at least one active persisted
            outer output role has ``support_policy != "none"`` and could
            transitively reference this intermediate at runtime.
    """

    call_path: list[str]
    operation: str
    role: str
    artifact_type: str
    required: bool
    consumed_by: list[str] = []
    eligible_as_referenced_support: bool = False


class CallbackOutputSpec(BaseModel):
    """One output role declared by a configured callback target."""

    role: str
    artifact_type: str
    required: bool


class EphemeralCallbackRetention(BaseModel):
    """Static retention view for one configured ``CalledOperation`` callback.

    Attributes:
        key: Selection key bound in ``called_operations``.
        operation: Registered name of the callback target.
        kind: Whether the callback target is a creator or static composite.
        outputs: Outer output roles declared on the callback target (ephemeral
            at the parent step boundary unless re-emitted on the parent).
        ephemeral_composite_outputs: Unexported internal outputs when the
            callback target is a composite.
    """

    key: str
    operation: str
    kind: Literal["creator", "composite"]
    outputs: list[CallbackOutputSpec] = []
    ephemeral_composite_outputs: list[EphemeralCompositeOutputRetention] = []


class DiagnosticsRetention(BaseModel):
    """Operational diagnostics stored outside scientific artifact tables."""

    location: str = "_artisan/diagnostics/"
    excluded_from_publication_export: bool = True
    contents: list[str] = list(_DIAGNOSTICS_CONTENTS)


class RetentionSummary(BaseModel):
    """Static pre-execution breakdown of persisted, ephemeral, and diagnostic data."""

    schema_version: Literal["1"] = "1"
    name: str
    kind: DefinitionKind
    source_module: str
    calls_operations: bool = False
    persisted_outputs: list[PersistedOutputRetention] = []
    ephemeral_composite_outputs: list[EphemeralCompositeOutputRetention] = []
    ephemeral_callback_outputs: list[EphemeralCallbackRetention] = []
    callback_note: str | None = None
    diagnostics_only: DiagnosticsRetention = Field(default_factory=DiagnosticsRetention)

    def format_text(self) -> str:
        """Render a compact human-readable preflight summary for terminals."""
        lines = [f"Retention: {self.name} ({self.kind})"]

        lines.append(f"Persisted outputs ({len(self.persisted_outputs)}):")
        if not self.persisted_outputs:
            lines.append("  (none)")
        else:
            for item in self.persisted_outputs:
                req = "required" if item.required else "optional"
                parts = [item.artifact_type, req, f"support: {item.support_policy}"]
                if item.bound_sources is not None:
                    if not item.emitted_under_params:
                        parts.append("not emitted under current params")
                    else:
                        parts.append(f"from {', '.join(item.bound_sources)}")
                lines.append(f"  - {item.role} ({', '.join(parts)})")

        if self.kind == "composite" or self.ephemeral_composite_outputs:
            lines.append(
                f"Ephemeral composite outputs ({len(self.ephemeral_composite_outputs)}):"
            )
            if not self.ephemeral_composite_outputs:
                lines.append("  (none)")
            else:
                for eph in self.ephemeral_composite_outputs:
                    path = ".".join(eph.call_path)
                    req = "required" if eph.required else "optional"
                    details = [eph.artifact_type, req]
                    if eph.consumed_by:
                        details.append(f"consumed by {', '.join(eph.consumed_by)}")
                    if eph.eligible_as_referenced_support:
                        details.append("eligible as referenced support")
                    lines.append(
                        f"  - {path} [{eph.operation}].{eph.role} ({', '.join(details)})"
                    )

        if self.ephemeral_callback_outputs:
            lines.append(
                f"Ephemeral callback outputs ({len(self.ephemeral_callback_outputs)}):"
            )
            for cb in self.ephemeral_callback_outputs:
                roles = (
                    ", ".join(f"{o.role}:{o.artifact_type}" for o in cb.outputs)
                    or "(none)"
                )
                lines.append(f"  - {cb.key} [{cb.operation}, {cb.kind}]: {roles}")
                for nested in cb.ephemeral_composite_outputs:
                    nested_path = ".".join(nested.call_path)
                    lines.append(
                        f"    - internal ephemeral: {nested_path} "
                        f"[{nested.operation}].{nested.role} ({nested.artifact_type})"
                    )

        if self.callback_note:
            lines.append(f"Callbacks: {self.callback_note}")

        export_note = (
            "excluded from PublicationExport"
            if self.diagnostics_only.excluded_from_publication_export
            else "included in PublicationExport"
        )
        lines.append(
            f"Diagnostics only: {self.diagnostics_only.location} "
            f"({', '.join(self.diagnostics_only.contents)}; {export_note})"
        )
        return "\n".join(lines)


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


def describe_retention(
    definition: type[OperationDefinition] | type[CompositeDefinition] | str,
    *,
    params: BaseModel | Mapping[str, object] | None = None,
    called_operations: Mapping[str, CalledOperation] | None = None,
) -> RetentionSummary:
    """Compute a static, zero-worker retention breakdown for one definition.

    Args:
        definition: An ``OperationDefinition`` class, ``CompositeDefinition``
            class, or registered string name.
        params: Optional parameter model or mapping used to compile parameter-
            dependent composites and validate operation parameters.
        called_operations: Optional configured callback bindings for creator
            operations.

    Returns:
        ``RetentionSummary`` classifying persisted outer outputs, support
        reference policies, ephemeral composite/callback intermediates, and
        diagnostics-only evidence.

    Raises:
        ArtisanError: With ``code=UNKNOWN_OPERATION`` when a string name is
            not registered.
        TypeError: When ``definition`` is neither a registered name nor a
            definition class.
        ValueError: When ``called_operations`` is passed for a curator, or when
            parameter/composition validation fails.
        ValidationError: When ``params`` fail Pydantic validation (including
            missing required parameters on a composite).
    """
    resolved = _resolve_definition(definition)
    if issubclass(resolved, OperationDefinition) and resolved._kind() == "curator":
        return _describe_curator_retention(
            resolved, params=params, called_operations=called_operations
        )

    plan = compile_definition(
        resolved, params=params, called_operations=called_operations
    )
    recipe = plan.recipe

    if issubclass(resolved, CompositeDefinition):
        return _describe_composite_retention(resolved, recipe)
    return _describe_creator_retention(resolved, recipe)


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


def _resolve_definition(
    definition: object,
) -> type[OperationDefinition] | type[CompositeDefinition]:
    if isinstance(definition, str):
        return _lookup_definition(definition)
    if isinstance(definition, type) and issubclass(
        definition, (OperationDefinition, CompositeDefinition)
    ):
        return definition
    msg = (
        "describe_retention() requires an OperationDefinition class, "
        "CompositeDefinition class, or registered name"
    )
    raise TypeError(msg)


def _describe_curator_retention(
    definition: type[OperationDefinition],
    *,
    params: BaseModel | Mapping[str, object] | None,
    called_operations: Mapping[str, CalledOperation] | None,
) -> RetentionSummary:
    if called_operations:
        msg = "Curator operations do not support called_operations"
        raise ValueError(msg)
    if params is not None:
        instantiate_parameters(definition, params)
    persisted = [
        PersistedOutputRetention(
            role=role,
            artifact_type=spec.artifact_type,
            required=spec.required,
            support_policy=_support_policy(spec.artifact_type),
            derives_from=(
                {k: list(v) for k, v in spec.derives_from.items()}
                if spec.derives_from is not None
                else None
            ),
            optional_parent_roles=list(spec.optional_parent_roles),
        )
        for role, spec in definition.outputs.items()
    ]
    return RetentionSummary(
        name=definition.name,
        kind="curator",
        source_module=definition.__module__,
        calls_operations=False,
        persisted_outputs=persisted,
    )


def _describe_creator_retention(
    definition: type[OperationDefinition],
    recipe: ExecutionRecipe,
) -> RetentionSummary:
    persisted = [
        PersistedOutputRetention(
            role=role,
            artifact_type=spec.artifact_type,
            required=spec.required,
            support_policy=_support_policy(spec.artifact_type),
            derives_from=(
                {k: list(v) for k, v in spec.derives_from.items()}
                if spec.derives_from is not None
                else None
            ),
            optional_parent_roles=list(spec.optional_parent_roles),
        )
        for role, spec in definition.outputs.items()
    ]
    callbacks = _extract_callbacks(recipe)
    calls_ops = bool(definition.calls_operations)
    callback_note = _callback_note(calls_ops, callbacks)
    return RetentionSummary(
        name=definition.name,
        kind="creator",
        source_module=definition.__module__,
        calls_operations=calls_ops,
        persisted_outputs=persisted,
        ephemeral_callback_outputs=callbacks,
        callback_note=callback_note,
    )


def _describe_composite_retention(
    definition: type[CompositeDefinition],
    recipe: ExecutionRecipe,
) -> RetentionSummary:
    analysis = _analyze_composite_recipe(recipe)
    persisted = [
        PersistedOutputRetention(
            role=out.role,
            artifact_type=out.artifact_type,
            required=out.required,
            support_policy=_support_policy(out.artifact_type),
            bound_sources=list(analysis.exports.get(out.role, [])),
            emitted_under_params=bool(analysis.exports.get(out.role, [])),
        )
        for out in recipe.outputs
    ]
    any_support = any(
        item.emitted_under_params and item.support_policy != "none"
        for item in persisted
    )
    ephemeral = [
        EphemeralCompositeOutputRetention(
            call_path=item.call_path,
            operation=item.operation,
            role=item.role,
            artifact_type=item.artifact_type,
            required=item.required,
            consumed_by=item.consumed_by,
            eligible_as_referenced_support=any_support,
        )
        for item in analysis.ephemeral_outputs
    ]
    callbacks = _extract_callbacks(recipe)
    callback_note = _callback_note(False, callbacks)
    return RetentionSummary(
        name=definition.name,
        kind="composite",
        source_module=definition.__module__,
        calls_operations=False,
        persisted_outputs=persisted,
        ephemeral_composite_outputs=ephemeral,
        ephemeral_callback_outputs=callbacks,
        callback_note=callback_note,
    )


def _extract_callbacks(recipe: ExecutionRecipe) -> list[EphemeralCallbackRetention]:
    callbacks: list[EphemeralCallbackRetention] = []
    for cb in recipe.called_operations:
        nested_ephemeral: list[EphemeralCompositeOutputRetention] = []
        if cb.composite_recipe is not None:
            cb_analysis = _analyze_composite_recipe(cb.composite_recipe)
            nested_ephemeral = [
                EphemeralCompositeOutputRetention(
                    call_path=item.call_path,
                    operation=item.operation,
                    role=item.role,
                    artifact_type=item.artifact_type,
                    required=item.required,
                    consumed_by=item.consumed_by,
                    eligible_as_referenced_support=False,
                )
                for item in cb_analysis.ephemeral_outputs
            ]
        assert cb.definition.kind != "curator"
        callbacks.append(
            EphemeralCallbackRetention(
                key=cb.key,
                operation=cb.definition.name,
                kind=cb.definition.kind,
                outputs=[
                    CallbackOutputSpec(
                        role=out.role,
                        artifact_type=out.artifact_type,
                        required=out.required,
                    )
                    for out in cb.outputs
                ],
                ephemeral_composite_outputs=nested_ephemeral,
            )
        )
    return callbacks


def _callback_note(
    calls_operations: bool, callbacks: list[EphemeralCallbackRetention]
) -> str | None:
    if callbacks:
        return _CONFIGURED_CALLBACK_NOTE
    if calls_operations:
        return _RUNTIME_CALLBACK_NOTE
    return None


def _support_policy(artifact_type: str) -> SupportPolicy:
    if artifact_type == ArtifactTypes.ANY:
        return "runtime_any"
    policy = ArtifactTypeDef.get(artifact_type).reference_policy()
    return "reference_policy" if policy is not None else "none"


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
    "CallbackOutputSpec",
    "DiagnosticsRetention",
    "EphemeralCallbackRetention",
    "EphemeralCompositeOutputRetention",
    "PersistedOutputRetention",
    "RetentionSummary",
    "SupportPolicy",
    "compile_composite_structure",
    "describe_retention",
]
