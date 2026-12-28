"""Provider contract for running curators."""

from __future__ import annotations

from typing import ClassVar, Literal, Protocol, runtime_checkable

from artisan.orchestration.runners.assignment import AssignmentRunner


@runtime_checkable
class CuratorRunner(AssignmentRunner, Protocol):
    """A runner that can also run curators.

    A curator's unit uses the same methods as any other. Its worker also reads
    the pipeline's store, so a runner may declare ``supports_curators`` only if its
    workers can open the store's folders.
    """

    supports_curators: ClassVar[Literal[True]]
