"""Extensible artifact type namespace.

Provides ``ArtifactTypes``, a facade that supports both built-in types
(with IDE autocomplete) and dynamically registered types. Built-in values
are string-compatible enum members: ``ArtifactTypes.CSV == "csv"`` is True.
"""

from __future__ import annotations

import sys
from collections.abc import Iterator
from enum import StrEnum
from typing import Any, ClassVar

from artisan._registration import register, registration_view


class _BuiltinArtifactType(StrEnum):
    """Private enum for built-in types — gives IDE autocomplete."""

    METRIC = "metric"
    FILE_REF = "file_ref"
    CONFIG = "config"
    CSV = "csv"
    ARRAY = "array"


class _DynamicAttributes(dict[tuple[type, str], str]):
    def __setitem__(self, key: tuple[type, str], value: str) -> None:
        namespace, name = key
        setattr(namespace, name, value)
        super().__setitem__(key, value)


class _ArtifactTypesMeta(type):
    """Metaclass enabling ``in`` checks and iteration on ArtifactTypes."""

    def __contains__(cls, item: object) -> bool:
        """Check if a type key is registered."""
        if not isinstance(item, str):
            return False
        return item in registration_view(cls._registry)

    def __iter__(cls) -> Iterator[str]:
        """Iterate over all registered type keys."""
        return iter(registration_view(cls._registry))

    def __getattribute__(cls, name: str) -> Any:
        if name == name.upper():
            registered = cls._attributes
            attributes = registration_view(registered)
            if attributes is not registered:
                for owner in cls.__mro__:
                    key = (owner, name)
                    if key in attributes and attributes[key] != registered.get(key):
                        return attributes[key]
                    if name in vars(owner):
                        break
        return super().__getattribute__(name)

    def __dir__(cls) -> list[str]:
        attributes = registration_view(cls._attributes)
        names = {name for owner, name in attributes if owner in cls.__mro__}
        return sorted(set(super().__dir__()) | names)


class ArtifactTypes(metaclass=_ArtifactTypesMeta):
    """Public API for all artifact types — built-in and dynamic.

    Built-in types have IDE autocomplete via ClassVar assignments.
    Dynamic types are added at registration time via ``register()``.

    Examples:
        >>> str(ArtifactTypes.CSV)
        'csv'
        >>> "csv" in ArtifactTypes
        True
    """

    METRIC: ClassVar[str] = _BuiltinArtifactType.METRIC
    FILE_REF: ClassVar[str] = _BuiltinArtifactType.FILE_REF
    CONFIG: ClassVar[str] = _BuiltinArtifactType.CONFIG
    CSV: ClassVar[str] = _BuiltinArtifactType.CSV
    ARRAY: ClassVar[str] = _BuiltinArtifactType.ARRAY

    ANY: ClassVar[str] = "any"
    """Wildcard sentinel for specs: "accept/produce any concrete type."

    NOT a registered type — cannot appear on concrete ``Artifact`` instances.
    Used only in ``InputSpec`` and ``OutputSpec`` declarations.
    """

    _registry: ClassVar[dict[str, str]] = {
        m.value: m.value for m in _BuiltinArtifactType
    }

    _attributes: ClassVar[_DynamicAttributes] = _DynamicAttributes()

    @classmethod
    def register(cls, key: str) -> str:
        """Register a type key, returning its existing value when already present.

        Called automatically by ``ArtifactTypeDef.__init_subclass__``.
        Also sets ``ArtifactTypes.<KEY>`` as a class attribute for
        runtime dot-access (no IDE autocomplete for dynamic types).

        Args:
            key: Artifact type key (e.g. "data_record").

        Returns:
            The registered type string.
        """
        caller_module = sys._getframe(1).f_globals.get("__name__")
        register(caller_module, lambda: cls._register_key(key))
        return registration_view(cls._registry)[key]

    @classmethod
    def _register_key(cls, key: str) -> bool:
        keys = registration_view(cls._registry)
        if key in keys:
            return False
        keys[key] = key
        registration_view(cls._attributes)[cls, key.upper()] = key
        return True

    @classmethod
    def all(cls) -> list[str]:
        """Return all registered type keys."""
        return list(registration_view(cls._registry))

    @classmethod
    def is_registered(cls, key: str) -> bool:
        """Return True if the given type key is in the registry."""
        return key in registration_view(cls._registry)

    @classmethod
    def matches(cls, spec_type: str, concrete_type: str) -> bool:
        """Check if a concrete type satisfies a spec type constraint.

        Args:
            spec_type: The type declared on a spec (may be ANY).
            concrete_type: The type on a concrete artifact.

        Returns:
            True if spec_type is ANY or spec_type equals concrete_type.
        """
        if spec_type == cls.ANY:
            return True
        return spec_type == concrete_type
