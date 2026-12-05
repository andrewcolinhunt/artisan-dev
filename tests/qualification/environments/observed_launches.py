"""Observe real local provider deliveries at the launch boundary."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace

from artisan.orchestration.runner_api import (
    AdmittedAssignment,
    AdmittedCurator,
    AssignmentDispatch,
    AssignmentHandle,
    AssignmentSoftware,
    CuratorDispatch,
    CuratorHandle,
    LocalRunner,
)


class ObservedLaunches:
    def __init__(
        self, runner: LocalRunner, *, environment: dict[str, str] | None = None
    ) -> None:
        self.runner = runner
        self.resolve = runner.resolve
        self.resolve_curator = runner.resolve_curator
        self.name = runner.name
        self.environment = environment or {}
        self.packs: list[tuple[AssignmentHandle | CuratorHandle, ...]] = []

    def _dispatch[DispatchT: (AssignmentDispatch, CuratorDispatch)](
        self, dispatch: DispatchT
    ) -> DispatchT:
        return replace(
            dispatch, runtime_env={**dispatch.runtime_env, **self.environment}
        )

    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[AssignmentHandle, ...]:
        handles = self.runner.launch(
            assignments, software=software, dispatch=self._dispatch(dispatch)
        )
        self.packs.append(handles)
        return handles

    def launch_curator(
        self,
        curator: AdmittedCurator,
        *,
        software: AssignmentSoftware,
        dispatch: CuratorDispatch,
    ) -> CuratorHandle:
        handle = self.runner.launch_curator(
            curator, software=software, dispatch=self._dispatch(dispatch)
        )
        self.packs.append((handle,))
        return handle
