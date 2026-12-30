"""One fresh top-down snapshot boundary per ordinary store query."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
from typing import Concatenate, Literal, Protocol

from fsspec import AbstractFileSystem

from artisan.errors import ArtifactIntegrityError, StoreIntegrityError
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.query_view import QueryScope, QueryView
from artisan.storage.core.store_format import assert_retained_store
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_store import (
    open_retained_store,
    resolve_store_files_root,
)


class RetainedStoreReadScope:
    """Share one top-down pinned snapshot across nested artifact/provenance queries."""

    def __init__(self, committer: RetainedCommitter) -> None:
        self.committer = committer
        self._current: ContextVar[FixedStoreView | None] = ContextVar(
            "artisan_store_read", default=None
        )

    @property
    def files_root(self) -> str:
        """Return the managed carrier root bound to the store."""
        return self.committer.files_root

    @property
    def view(self) -> FixedStoreView | None:
        """Return only the calling query's view, when a query is active."""
        return self._current.get()

    def validate_binding(
        self, root: str, fs: AbstractFileSystem, storage_options: dict[str, str]
    ) -> None:
        """Reject a facade bound to another store or filesystem instance."""
        if (
            root != self.committer.delta_root
            or fs is not self.committer.fs
            or storage_options != self.committer.storage_options
        ):
            msg = "Store query scope belongs to another store binding"
            raise StoreIntegrityError(msg)
        assert_retained_store(root, fs)

    @contextmanager
    def activate(self) -> Iterator[None]:
        """Pin a fresh top-down snapshot for the duration of this query."""
        if self.view is not None:
            yield
            return
        view = FixedStoreView(self.committer, self.committer.capture_snapshot())
        token = self._current.set(view)
        try:
            yield
        finally:
            self._current.reset(token)


def bind_store_reads(
    root: str,
    fs: AbstractFileSystem,
    storage_options: dict[str, str],
    *,
    files_root: str | None,
    view: QueryView | None,
    scope: QueryScope | None,
    reader: Literal["artifact", "provenance"],
) -> tuple[QueryScope | None, str | None]:
    """Bind a reader to supplied visibility or create its ordinary read scope."""
    if view is not None and scope is not None:
        msg = "A store cannot combine fixed and fresh store visibility"
        raise ValueError(msg)
    source = view if view is not None else scope
    if source is None:
        files_root = resolve_store_files_root(root, files_root, protocols=fs.protocol)
        scope = RetainedStoreReadScope(
            open_retained_store(
                root, files_root, fs=fs, storage_options=storage_options
            )
        )
        source = scope
    if (
        reader == "provenance"
        and files_root is not None
        and files_root != source.files_root
    ):
        msg = "Provenance store has another managed files root"
        raise StoreIntegrityError(msg)
    source.validate_binding(root, fs, storage_options)
    if reader == "artifact" and files_root != source.files_root:
        msg = "Artifact store has another managed files root"
        raise ArtifactIntegrityError(msg)
    return scope, source.files_root


def active_query_view(
    fixed_view: QueryView | None, scope: QueryScope | None
) -> QueryView | None:
    """Resolve the fixed or currently active view for this caller."""
    return fixed_view if scope is None else scope.view


def require_query_view(
    fixed_view: QueryView | None, scope: QueryScope | None
) -> QueryView:
    """Resolve this caller's active view."""
    view = active_query_view(fixed_view, scope)
    if view is None:
        msg = "Table reads require an active query scope"
        raise RuntimeError(msg)
    return view


class _ScopedStore(Protocol):
    _read_scope: QueryScope | None


def with_read_scope[T: _ScopedStore, **P, R](
    method: Callable[Concatenate[T, P], R],
) -> Callable[Concatenate[T, P], R]:
    """Bind ordinary queries to a top-down snapshot while preserving fixed reads."""

    @wraps(method)
    def read(self: T, /, *args: P.args, **kwargs: P.kwargs) -> R:
        if self._read_scope is None:
            return method(self, *args, **kwargs)
        with self._read_scope.activate():
            return method(self, *args, **kwargs)

    return read
