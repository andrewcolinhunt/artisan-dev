"""Qualification-only actual-handle observation; it never invents a receipt."""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence

from artisan.modal import ModalRunner
from artisan.orchestration.runner_api import (
    AdmittedAssignment,
    AssignmentDispatch,
    AssignmentHandle,
    AssignmentLaunchError,
    AssignmentSoftware,
    CompiledPlan,
    OwnershipState,
    RunnerResources,
)


def wait_closed(handles: Sequence[AssignmentHandle], deadline: float) -> None:
    while True:
        states = [handle.ownership_state() for handle in handles]
        if all(state == OwnershipState.CLOSED for state in states):
            return
        if OwnershipState.UNKNOWN in states or time.monotonic() >= deadline:
            msg = "Qualification owners did not establish closure"
            raise AssertionError(msg)
        time.sleep(0.05)


class ObservedRunner:
    """Capture the actual provider handles returned by each launch."""

    name = "modal"

    def __init__(
        self,
        delegate: ModalRunner,
        *,
        on_dispatch: Callable[[AssignmentDispatch], None] | None = None,
    ) -> None:
        self.delegate = delegate
        self.on_dispatch = on_dispatch
        self.handles: list[AssignmentHandle] = []

    def resolve(
        self,
        plan: CompiledPlan,
        runner_resources: RunnerResources,
        *,
        application_modules: tuple[str, ...] = (),
    ) -> AssignmentSoftware:
        return self.delegate.resolve(
            plan, runner_resources, application_modules=application_modules
        )

    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[AssignmentHandle, ...]:
        if self.on_dispatch is not None:
            self.on_dispatch(dispatch)
        try:
            handles = self.delegate.launch(
                assignments, software=software, dispatch=dispatch
            )
        except AssignmentLaunchError as error:
            self.handles.extend(error.handles)
            raise
        self.handles.extend(handles)
        return handles
