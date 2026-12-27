"""Mark curators that never read the store, or that read only a fixed view of it."""

from __future__ import annotations

from collections.abc import Callable
from typing import Literal

type StoreAccess = Literal["none", "view"]


def store_free[MethodT: Callable[..., object]](execute_curator: MethodT) -> MethodT:
    """Declare that ``execute_curator`` works on its input IDs and never reads the store.

    Its step then runs as one unit on the records that creator steps use. It
    receives no ``artifact_store``. It must return a ``PassthroughResult`` that
    names only its inputs, or an ``ArtifactStreamResult``. A subclass that
    overrides the method loses the declaration.
    """
    vars(execute_curator)["store_access"] = "none"
    return execute_curator


def store_view[MethodT: Callable[..., object]](execute_curator: MethodT) -> MethodT:
    """Declare that ``execute_curator`` reads the store only through ``artifact_store``.

    As :func:`store_free`, but the method receives a read-only ``artifact_store``
    that shows the store as it was when the step was admitted. The step is reused
    only if all its queries were about its own inputs, because later results can
    change every other answer.
    """
    vars(execute_curator)["store_access"] = "view"
    return execute_curator


def store_access(definition: type) -> StoreAccess | None:
    """Return what a curator declares about the store, or None without a declaration."""
    return getattr(getattr(definition, "execute_curator", None), "store_access", None)
