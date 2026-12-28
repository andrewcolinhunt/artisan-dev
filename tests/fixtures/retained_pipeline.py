"""Native worker fixture for pipeline controller tests."""

from __future__ import annotations

import threading
from typing import ClassVar, Literal

from artisan.composites.base.compiled import CompiledPlan
from artisan.schemas.operation_config.runner_resources import RunnerResources
from fixtures.retained_execution import BaseNativeRunner, NativeSoftware


class NativePipelineRunner(BaseNativeRunner):
    supports_curators: ClassVar[Literal[True]] = True

    def __init__(self) -> None:
        super().__init__()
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
