"""CompositeDefinition base class and subclass validation.

Composites are reusable compositions of operations with declared I/O.
Subclass validation, role-doc generation, and the composite registry live here.
"""

from __future__ import annotations

import sys
from collections.abc import Mapping
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Literal,
)

from pydantic import BaseModel, ConfigDict, Field

from artisan._registration import register, registration_view
from artisan.operations.base._param_docs import validate_params_documented
from artisan.operations.base._role_docs import (
    append_role_docs,
    get_registered,
    validate_registry_metadata,
    validate_role_enums,
)
from artisan.operations.base.operation_example import OperationExample
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.specs.input_spec import InputSpec
from artisan.schemas.specs.output_spec import OutputSpec

if TYPE_CHECKING:
    from artisan.composites.base.composite_context import CompositeContext
    from artisan.registry.models import OperationMetadata, OperationSummary


class CompositeDefinition(BaseModel):
    """Base class for composite operations.

    Subclasses declare input/output specs, implement compose(), and are
    automatically validated and registered on definition.
    """

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    _registry: ClassVar[dict[str, type[CompositeDefinition]]] = {}
    _name_collisions: ClassVar[list[tuple[str, str, str]]] = []
    """Dropped registration attempts: (name, first_module, second_module)."""

    name: ClassVar[str] = ""
    version: ClassVar[str] = "1"
    cacheable: ClassVar[bool] = True
    description: ClassVar[str] = ""
    examples: ClassVar[list[OperationExample]] = []
    """Author-declared usage examples. Surfaced by ``artisan.registry.examples(name)``."""

    tags: ClassVar[list[str]] = []
    """Free-form tags for agent-side filtering."""

    internal: ClassVar[bool] = False
    """When True, exclude from default ``list_operations()`` listings."""

    inputs: ClassVar[dict[str, InputSpec]] = {}

    outputs: ClassVar[dict[str, OutputSpec]] = {}

    independent_input_streams: ClassVar[bool] = False
    """If True, root input roles can have different lengths and run as one stream."""

    shared_input_roles: ClassVar[tuple[str, ...]] = ()
    """Required singleton input roles attached once to every root partition."""

    runner_resources: RunnerResources = Field(
        default_factory=lambda: RunnerResources.model_validate({})
    )
    """Default worker allocation when this composite is submitted as a step."""

    batch_strategy: BatchStrategy = Field(
        default_factory=lambda: BatchStrategy.model_validate({})
    )
    """Default root input partitioning and worker packing; ignored when nested."""

    group_by: GroupByStrategy | None = None
    """Default root input pairing; nested composites expand without regrouping."""

    def compose(self, ctx: CompositeContext) -> None:
        """Wire internal operations together.

        Args:
            ctx: Composite context providing input(), call(), and output().

        Raises:
            NotImplementedError: If not overridden by subclass.
        """
        msg = f"{self.__class__.__name__} must implement compose()"
        raise NotImplementedError(msg)

    @classmethod
    def __pydantic_init_subclass__(cls, **kwargs: Any) -> None:
        """Validate subclass declarations, generate role docs, and register."""
        super().__pydantic_init_subclass__(**kwargs)

        if not cls.name:
            return

        cls._validate_registry_metadata()

        if cls.compose is CompositeDefinition.compose:
            msg = f"{cls.__name__} must implement compose() method"
            raise TypeError(msg)

        validate_role_enums(cls)
        append_role_docs(cls)
        cls._validate_params_documented()

        register(cls.__module__, lambda: CompositeDefinition._register_class(cls))

    @staticmethod
    def _register_class(composite: type[CompositeDefinition]) -> bool:
        composites = registration_view(CompositeDefinition._registry)
        existing: type[Any] | None = composites.get(composite.name)
        if existing is None:
            op_mod = sys.modules.get("artisan.operations.base.operation_definition")
            op_base = getattr(op_mod, "OperationDefinition", None)
            if op_base is not None:
                existing = registration_view(op_base._registry).get(composite.name)
        if existing is None:
            composites[composite.name] = composite
        elif existing is not composite:
            collisions = registration_view(CompositeDefinition._name_collisions)
            collisions.append(
                (composite.name, existing.__module__, composite.__module__)
            )
        return existing is not composite

    @classmethod
    def _validate_registry_metadata(cls) -> None:
        """Validate metadata consumed by registry serialization and discovery."""
        validate_registry_metadata(cls)

    @classmethod
    def _validate_params_documented(cls) -> None:
        """Fail-fast if any ``Params`` field lacks a description source."""
        validate_params_documented(cls, label="Composite")

    @classmethod
    def _copy_examples(cls) -> list[OperationExample]:
        """Return examples without exposing mutable class-level model data."""
        return [example.model_copy(deep=True) for example in cls.examples]

    @classmethod
    def _kind(cls) -> Literal["composite"]:
        """Return ``"composite"`` for registry payloads."""
        return "composite"

    @classmethod
    def to_summary(cls) -> OperationSummary:
        """Return the lightweight ``OperationSummary`` for ``list_operations()``."""
        from artisan.registry.models import OperationSummary

        return OperationSummary(
            name=cls.name,
            kind="composite",
            description=cls.description,
            input_roles=list(cls.inputs.keys()),
            output_roles=list(cls.outputs.keys()),
            tags=list(cls.tags),
        )

    @classmethod
    def to_metadata(
        cls,
        *,
        params: BaseModel | Mapping[str, object] | None = None,
    ) -> OperationMetadata:
        """Return the full ``OperationMetadata`` for ``describe(name)``.

        Args:
            params: Optional parameters used to compile the composite's
                internal structure. When omitted and ``Params`` has required
                fields without defaults, ``composition.status`` is reported as
                ``"requires_params"`` instead of raising ``ValidationError``.
        """
        from artisan.registry.models import OperationMetadata
        from artisan.registry.retention import compile_composite_structure
        from artisan.registry.schemas import (
            input_spec_metadata,
            output_spec_metadata,
            params_schema_for,
        )

        return OperationMetadata(
            **cls.to_summary().model_dump(),
            inputs={
                role: input_spec_metadata(spec) for role, spec in cls.inputs.items()
            },
            outputs={
                role: output_spec_metadata(spec) for role, spec in cls.outputs.items()
            },
            params_schema=params_schema_for(cls),
            examples=cls._copy_examples(),
            source_module=cls.__module__,
            calls_operations=False,
            composition=compile_composite_structure(cls, params=params),
        )

    @classmethod
    def get(cls, name: str) -> type[CompositeDefinition]:
        """Look up a composite class by name.

        Args:
            name: Composite name.

        Returns:
            The CompositeDefinition subclass.

        Raises:
            KeyError: If name is not registered.
        """
        result: type[CompositeDefinition] = get_registered(
            name, registration_view(cls._registry), "composite"
        )
        return result

    @classmethod
    def get_all(cls) -> dict[str, type[CompositeDefinition]]:
        """Return a copy of the composite registry."""
        return dict(registration_view(cls._registry))
