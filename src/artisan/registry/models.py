"""Pydantic shapes for the registry's agent-facing payload.

Two-tier disclosure: ``OperationSummary`` for list views, ``OperationMetadata``
(which inherits the summary fields) for full describe payloads. These two
payloads carry ``schema_version`` for consumers handling schema upgrades.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

from artisan.operations.base.operation_example import OperationExample

DefinitionKind = Literal["creator", "curator", "composite"]


class OperationSummary(BaseModel):
    """Lightweight summary surfaced by ``list_operations()``.

    Attributes:
        schema_version: Pinned to ``"1"`` for v1 payloads. Adding new
            ``kind`` literals or optional fields does not bump the version;
            removing or renaming does.
        name: Operation identifier used for registry lookup.
        kind: Whether the definition is a creator, a store-bound curator, or
            a static composite.
        description: Human-readable summary from ``description``.
        input_roles: Role names declared in ``inputs``.
        output_roles: Role names declared in ``outputs``.
        tags: Author-declared tags for agent-side filtering.
    """

    schema_version: Literal["1"] = "1"
    name: str
    kind: DefinitionKind
    description: str
    input_roles: list[str]
    output_roles: list[str]
    tags: list[str] = []


class InputSpecMetadata(BaseModel):
    """Wire shape for a single ``InputSpec``.

    Attributes:
        artifact_type: Expected artifact type string.
        required: Whether the input is required.
        description: Human-readable description from the spec.
        materialize: Whether input artifacts have content written to disk and
            their ``materialized_path`` set. Both modes pass Artifact models.
        hydrate: Whether artifact content is loaded (False for ID-only).
        with_associated: Associated artifact types auto-resolved via provenance.
        resolve_references: Whether direct config reference markers are resolved.
        has_default: True when ``InputSpec.default`` declares fixed default
            artifacts (e.g. pinned weights).
    """

    artifact_type: str
    required: bool
    description: str
    materialize: bool
    hydrate: bool = True
    with_associated: list[str] = []
    resolve_references: bool = False
    has_default: bool = False


class OutputSpecMetadata(BaseModel):
    """Wire shape for a single ``OutputSpec``.

    Attributes:
        artifact_type: Artifact type this output produces.
        required: Whether the output role must contain artifacts. A missing or
            empty required output fails execution validation.
        description: Human-readable description from the spec.
        derives_from: Declared lineage parent namespaces (``inputs``/``outputs``),
            or ``None`` for composites and passthrough outputs.
        optional_parent_roles: Declared parent roles that may be absent from an
            individual result.
    """

    artifact_type: str
    required: bool
    description: str
    derives_from: dict[str, list[str]] | None = None
    optional_parent_roles: list[str] = []


class CompositeCallMetadata(BaseModel):
    """One statically compiled call inside a ``CompositeDefinition``.

    Attributes:
        call_path: Nested call-name path (e.g. ``["score"]`` or ``["sub", "score"]``).
        operation: Registered name of the called operation or composite.
        kind: Whether the callee is a creator or nested composite.
        inputs: Input role mapped to source labels (``input:<role>``,
            ``<call>.<role>``, or ``constant:<artifact_id>``).
        output_roles: Output role names declared by the callee.
        params: Resolved parameter values passed to this call when compiled.
    """

    call_path: list[str]
    operation: str
    kind: Literal["creator", "composite"]
    inputs: dict[str, list[str]]
    output_roles: list[str]
    params: dict[str, Any] = Field(default_factory=dict)


class EphemeralOutputMetadata(BaseModel):
    """One internal creator output not bound to the composite's outer outputs.

    Attributes:
        call_path: Nested call-name path of the producing leaf creator.
        operation: Registered name of the producing leaf creator.
        role: Unexported output role on that creator.
        artifact_type: Artifact type emitted on that role.
        required: Whether the child role is required.
        consumed_by: Downstream leaf call paths reading this role, or ``[]``.
    """

    call_path: list[str]
    operation: str
    role: str
    artifact_type: str
    required: bool
    consumed_by: list[str] = []


class CompositeStructureMetadata(BaseModel):
    """Static internal wiring summary for a ``CompositeDefinition``.

    Attributes:
        status: ``"compiled_defaults"`` when default params compiled cleanly,
            ``"compiled_params"`` when explicit params were compiled, or
            ``"requires_params"`` when default compilation lacked required
            ``Params`` fields.
        required_params: Missing required parameter field names when
            ``status == "requires_params"``.
        calls: Flattened ordered internal calls across nested composites.
        exports: Outer output role mapped to bound source labels.
        ephemeral_outputs: Internal leaf outputs not bound to outer exports.
    """

    status: Literal["compiled_defaults", "compiled_params", "requires_params"]
    required_params: list[str] = []
    calls: list[CompositeCallMetadata] = []
    exports: dict[str, list[str]] = {}
    ephemeral_outputs: list[EphemeralOutputMetadata] = []


class OperationMetadata(OperationSummary):
    """Full describe payload — inherits summary fields, adds shape detail.

    Attributes:
        inputs: Role to ``InputSpecMetadata`` mapping.
        outputs: Role to ``OutputSpecMetadata`` mapping.
        params_schema: JSON Schema for the op's ``Params`` class, with
            descriptions merged from docstring or ``Field``.
        examples: Author-declared usage examples.
        source_module: Importable module path the op was registered from.
        class_name: Python class name of the definition.
        import_path: Canonical ``module:Qualname`` import path.
        group_by: Default input pairing strategy name, or ``None``.
        independent_input_streams: Whether input roles may have unequal lengths.
        has_command_environment: Whether the definition declares a command
            ``Environment`` separately from worker software.
        calls_operations: Whether this command op invokes callback operations.
        composition: Static composite structure for ``kind == "composite"``,
            else ``None``.
    """

    inputs: dict[str, InputSpecMetadata]
    outputs: dict[str, OutputSpecMetadata]
    params_schema: dict[str, Any]
    examples: list[OperationExample] = []
    source_module: str
    class_name: str = ""
    import_path: str = ""
    group_by: str | None = None
    independent_input_streams: bool = False
    has_command_environment: bool = False
    calls_operations: bool = False
    composition: CompositeStructureMetadata | None = None


class DiscoverySource(BaseModel):
    """One module that ``discover()`` imported.

    Attributes:
        kind: Origin category — ``"builtin"`` for Artisan's own ops,
            ``"manual"`` for kwarg/env-var modules, ``"application"`` for
            operation modules declared via ``__artisan_operations__`` on an
            authorized module.
        module: Dotted Python module path.
        classes_registered: Names of ``OperationDefinition`` and
            ``CompositeDefinition`` subclasses registered by importing this
            module.
    """

    kind: Literal["builtin", "manual", "application"]
    module: str
    classes_registered: list[str] = []


class DiscoveryError(BaseModel):
    """One module that failed to import during ``discover()``.

    ``discover()`` does not re-raise these; they're collected in the report
    so agents can self-diagnose missing extras or broken packages.

    Attributes:
        module: Dotted Python module path that failed.
        error_type: Exception class name (e.g. ``"ModuleNotFoundError"``).
        error_message: ``str(exc)`` from the caught exception.
    """

    module: str
    error_type: str
    error_message: str


class NameCollision(BaseModel):
    """Two modules registered definitions under the same ``name``.

    First registration wins; the second is dropped and recorded here.

    Attributes:
        name: The colliding operation or composite name.
        first_module: Source module of the winning registration.
        second_module: Source module of the dropped registration.
    """

    name: str
    first_module: str
    second_module: str


class DiscoveryReport(BaseModel):
    """Outcome of one ``discover()`` invocation.

    Attributes:
        operations_count: Number of public registered definitions (operations
            and composites) in the registry after discovery.
        composites_count: Number of public registered composites in the
            registry after discovery.
        sources: One entry per imported module.
        errors: One entry per failed import (not raised).
        name_collisions: One entry per duplicate-name registration attempt.
    """

    operations_count: int
    composites_count: int = 0
    sources: list[DiscoverySource]
    errors: list[DiscoveryError] = []
    name_collisions: list[NameCollision] = []


__all__ = [
    "CompositeCallMetadata",
    "CompositeStructureMetadata",
    "DefinitionKind",
    "DiscoveryError",
    "DiscoveryReport",
    "DiscoverySource",
    "EphemeralOutputMetadata",
    "InputSpecMetadata",
    "NameCollision",
    "OperationExample",
    "OperationMetadata",
    "OperationSummary",
    "OutputSpecMetadata",
]
