"""CompositeDefinition base class and subclass validation.

Composites are reusable compositions of operations with declared I/O.
Subclass validation, role-doc generation, and the composite registry live here.
"""

from __future__ import annotations

from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
)

from pydantic import BaseModel, ConfigDict, Field

from artisan._registration import register, registration_view
from artisan.operations.base._role_docs import (
    append_role_docs,
    get_registered,
    validate_role_enums,
)
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.specs.input_spec import InputSpec
from artisan.schemas.specs.output_spec import OutputSpec

if TYPE_CHECKING:
    from artisan.composites.base.composite_context import CompositeContext


class CompositeDefinition(BaseModel):
    """Base class for composite operations.

    Subclasses declare input/output specs, implement compose(), and are
    automatically validated and registered on definition.
    """

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    _registry: ClassVar[dict[str, type[CompositeDefinition]]] = {}

    name: ClassVar[str] = ""
    version: ClassVar[str] = "1"
    cacheable: ClassVar[bool] = True
    description: ClassVar[str] = ""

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

        if cls.compose is CompositeDefinition.compose:
            msg = f"{cls.__name__} must implement compose() method"
            raise TypeError(msg)

        validate_role_enums(cls)
        append_role_docs(cls)

        register(cls.__module__, lambda: CompositeDefinition._register_class(cls))

    @staticmethod
    def _register_class(composite: type[CompositeDefinition]) -> bool:
        registration_view(CompositeDefinition._registry)[composite.name] = composite
        return True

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
