"""Native worker fixture for pipeline controller tests."""

from __future__ import annotations

import threading
from typing import ClassVar, Literal

from artisan.composites.base.compiled import CompiledPlan
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.storage.io.retained_commit import RetainedCommitter
from fixtures.retained_execution import NativeRunner, NativeSoftware


class NativePipelineRunner(NativeRunner):
    supports_curators: ClassVar[Literal[True]] = True

    def __init__(self, committer: RetainedCommitter) -> None:
        super().__init__(committer)
        self.entered = threading.Event()
        self.release = threading.Event()
        self.release.set()

    def resolve(
        self,
        plan: CompiledPlan,
        runner_resources: RunnerResources,
        *,
        application_modules: tuple[str, ...] = (),
    ) -> NativeSoftware:
        self.entered.set()
        assert self.release.wait(10)
        return super().resolve(plan, runner_resources)
