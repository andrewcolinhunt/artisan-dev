"""Isolate registry writes made by a discovery import."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from threading import RLock, get_ident, local
from typing import Any, cast

type _Registry = dict[Any, Any] | list[Any]
type _Registration = tuple[str | None, Callable[[], bool]]

_current = local()
_commit_lock = RLock()
_pending_by_thread: dict[int, set[str]] = {}


class PendingRegistrations:
    """A private view of the registries and the writes made against it."""

    def __init__(self, parent: PendingRegistrations | None = None) -> None:
        self._parent = parent
        self._views: list[tuple[_Registry, _Registry, _Registry]] = []
        self._registrations: list[_Registration] = []

    @property
    def modules(self) -> set[str]:
        return {module for module, _ in self._registrations if module is not None}

    def _copies[State: _Registry](self, registry: State) -> tuple[State, State]:
        for source, before, after in self._views:
            if source is registry:
                return cast(State, before), cast(State, after)
        base = self._parent.view(registry) if self._parent else registry
        before, after = cast(State, base.copy()), cast(State, base.copy())
        self._views.append((registry, before, after))
        return before, after

    def view[State: _Registry](self, registry: State) -> State:
        return self._copies(registry)[1]

    def before[State: _Registry](self, registry: State) -> State:
        return self._copies(registry)[0]

    def register(self, module: str | None, write: Callable[[], bool]) -> bool:
        if not write():
            return False
        self._registrations.append((module, write))
        return True

    def commit(self) -> PendingRegistrations:
        # Revalidate against current state: unrelated threads can register
        # during import, and import locks must never wait on our commit lock.
        with _commit_lock:
            final = PendingRegistrations(self._parent)
            _current.batch = final
            for module, write in self._registrations:
                final.register(module, write)
            for registry, before, after in final._views:
                target = self._parent.view(registry) if self._parent else registry
                if (
                    isinstance(target, dict)
                    and isinstance(before, dict)
                    and isinstance(after, dict)
                ):
                    for key, value in after.items():
                        if key not in before or before[key] is not value:
                            target[key] = value
                elif isinstance(target, list) and isinstance(after, list):
                    target.extend(after[len(before) :])
            if self._parent:
                self._parent._registrations.extend(final._registrations)
            return final


def registration_view[State: _Registry](registry: State) -> State:
    batch: PendingRegistrations | None = getattr(_current, "batch", None)
    if batch is None:
        return registry
    return batch.view(registry)


def register(module: str | None, write: Callable[[], bool]) -> None:
    batch: PendingRegistrations | None = getattr(_current, "batch", None)
    if batch is None:
        with _commit_lock:
            write()
    elif batch.register(module, write) and module is not None:
        with _commit_lock:
            _pending_by_thread.setdefault(get_ident(), set()).add(module)


def concurrent_registration_modules() -> set[str]:
    """Return modules with registrations staged by other threads."""
    caller = get_ident()
    with _commit_lock:
        return {
            module
            for owner, modules in _pending_by_thread.items()
            if owner != caller
            for module in modules
        }


@contextmanager
def pending_registrations() -> Iterator[PendingRegistrations]:
    parent: PendingRegistrations | None = getattr(_current, "batch", None)
    batch = PendingRegistrations(parent)
    _current.batch = batch
    try:
        yield batch
    finally:
        _current.batch = parent
        if parent is None:
            with _commit_lock:
                _pending_by_thread.pop(get_ident(), None)
