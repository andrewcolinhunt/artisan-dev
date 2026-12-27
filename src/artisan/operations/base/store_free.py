"""Mark curators that never read the store."""

from __future__ import annotations

from collections.abc import Callable
from typing import cast


def store_free[MethodT: Callable[..., object]](execute_curator: MethodT) -> MethodT:
    """Declare that ``execute_curator`` works on its input IDs and never reads the store.

    Its step then runs as one unit on the records that creator steps use. It
    receives no ``artifact_store``. It must return a ``PassthroughResult`` that
    names only its inputs, or an ``ArtifactStreamResult``. A subclass that
    overrides the method loses the declaration.
    """
    vars(execute_curator)["store_free"] = True
    return execute_curator


def is_store_free(execute_curator: object) -> bool:
    """Return whether a method carries the :func:`store_free` declaration."""
    return cast(bool, getattr(execute_curator, "store_free", False))
