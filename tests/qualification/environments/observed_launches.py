"""Observe real local provider deliveries at the launch boundary."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from typing import ClassVar, Literal

from artisan.orchestration.runner_api import (
    AdmittedAssignment,
    AssignmentDispatch,
    AssignmentHandle,
    AssignmentSoftware,
    LocalRunner,
)


class ObservedLaunches:
    supports_curators: ClassVar[Literal[True]] = True

    def __init__(
        self, runner: LocalRunner, *, environment: dict[str, str] | None = None
    ) -> None:
        self.runner = runner
        self.resolve = runner.resolve
        self.name = runner.name
        self.environment = environment or {}
        self.packs: list[tuple[AssignmentHandle, ...]] = []

    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[AssignmentHandle, ...]:
        dispatch = replace(
            dispatch, runtime_env={**dispatch.runtime_env, **self.environment}
        )
        handles = self.runner.launch(assignments, software=software, dispatch=dispatch)
        self.packs.append(handles)
        return handles
