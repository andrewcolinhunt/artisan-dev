"""Mark curators that only select among the artifacts they are given."""

from __future__ import annotations

from collections.abc import Callable
from typing import cast


def selects_inputs[MethodT: Callable[..., object]](execute_curator: MethodT) -> MethodT:
    """Declare that ``execute_curator`` returns input IDs and never reads the store.

    Its step then runs as one unit on the records that creator steps use. It
    receives no ``artifact_store`` and must return a ``PassthroughResult`` that
    names only its inputs. A subclass that overrides the method loses the
    declaration.
    """
    vars(execute_curator)["selects_inputs"] = True
    return execute_curator


def is_input_selection(execute_curator: object) -> bool:
    """Return whether a method carries the :func:`selects_inputs` declaration."""
    return cast(bool, getattr(execute_curator, "selects_inputs", False))
