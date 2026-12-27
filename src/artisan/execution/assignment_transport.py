"""Trusted compiled calls and persisted admission locators crossing worker transport."""

from __future__ import annotations

import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Self

from artisan.composites.base.compiled import CompiledPlan
from artisan.execution.compute.prepared import freeze_runtime_injections
from artisan.operations.base.store_access import store_access
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import AssignmentAttempt
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.utils.application_modules import validate_application_modules
from artisan.utils.configuration_secrets import validate_public_env

if TYPE_CHECKING:
    from artisan.schemas.execution.dispatch_receipt import DispatchEvent
    from artisan.schemas.execution.progress import UnitProgress


def _require_absolute_path(path: object, label: str) -> None:
    if not isinstance(path, Path) or not path.is_absolute() or ".." in path.parts:
        msg = f"{label} must be an explicit normalized absolute path"
        raise ValueError(msg)


@dataclass(frozen=True)
class AdmittedAssignment:
    """Trusted imported code paired with exact persisted input admission.

    A provider verifies and localizes that admission before worker science. Local
    artifact paths from temporary controller captures are never the transport API.
    """

    plan: CompiledPlan
    admission: AdmissionReference

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "admission", AdmissionReference.model_validate(self.admission)
        )
        if self.plan.recipe.digest != self.admission.attempt.recipe_digest:
            msg = "Assignment code differs from the admitted recipe"
            raise ValueError(msg)

    @property
    def attempt(self) -> AssignmentAttempt:
        """Return the exact persisted attempt without constructing scientific inputs."""
        return self.admission.attempt


@dataclass(frozen=True)
class AssignmentDispatch:
    """Local staged-admission roots and worker scratch for one step's units.

    ``store_root`` is for curators that read a view of the store. It reaches no
    other worker.

    Values in ``runtime_env`` are redacted from every record unless their names are
    in ``public_runtime_env``. Runners list the variables they add to say where a
    unit runs, such as a job ID, so that logs keep matching paths and numbers.
    """

    admissions_root: Path
    files_root: Path
    staging_root: Path
    working_root: Path
    runtime_env: Mapping[str, str] = field(default_factory=dict, repr=False)
    public_runtime_env: tuple[str, ...] = ()
    application_modules: tuple[str, ...] = ()
    preserve_working: bool = False
    preserve_staging: bool = False
    on_dispatch_event: Callable[[DispatchEvent], None] | None = field(
        default=None, repr=False, compare=False
    )
    on_unit_progress: Callable[[AssignmentAttempt, UnitProgress], None] | None = field(
        default=None, repr=False, compare=False
    )
    store_root: Path | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "application_modules",
            validate_application_modules(self.application_modules),
        )
        if self.store_root is not None:
            _require_absolute_path(self.store_root, "Store root")
        _require_absolute_path(self.admissions_root, "Admissions root")
        _require_absolute_path(self.files_root, "Files root")
        _require_absolute_path(self.staging_root, "Staging root")
        _require_absolute_path(self.working_root, "Worker scratch")
        object.__setattr__(
            self, "runtime_env", freeze_runtime_injections(self.runtime_env)
        )
        validate_public_env(self.runtime_env, self.public_runtime_env)


@dataclass(frozen=True)
class CuratorDispatch:
    """Store-bound transport roots and local worker scratch for curator execution.

    ``public_runtime_env`` has the same meaning as on ``AssignmentDispatch``.
    """

    delta_root: str
    files_root: str
    staging_root: str
    storage: StorageConfig
    working_root: Path
    runtime_env: Mapping[str, str] = field(default_factory=dict, repr=False)
    public_runtime_env: tuple[str, ...] = ()
    application_modules: tuple[str, ...] = ()
    preserve_working: bool = False
    preserve_staging: bool = False
    on_dispatch_event: Callable[[DispatchEvent], None] | None = field(
        default=None, repr=False, compare=False
    )
    on_unit_progress: Callable[[AssignmentAttempt, UnitProgress], None] | None = field(
        default=None, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "application_modules",
            validate_application_modules(self.application_modules),
        )
        _require_absolute_path(self.working_root, "Worker scratch")
        object.__setattr__(
            self, "runtime_env", freeze_runtime_injections(self.runtime_env)
        )
        validate_public_env(self.runtime_env, self.public_runtime_env)

    def for_assignments(self) -> AssignmentDispatch:
        """Derive local creator/composite dispatch roots from this store dispatch."""
        if not self.storage.is_local:
            msg = "Creator assignment dispatch requires a local filesystem store"
            raise ValueError(msg)
        fs = self.storage.filesystem()
        delta = Path(os.path.abspath(fs._strip_protocol(self.delta_root)))
        files = Path(os.path.abspath(fs._strip_protocol(self.files_root)))
        staging = Path(os.path.abspath(fs._strip_protocol(self.staging_root)))
        return AssignmentDispatch(
            admissions_root=delta / "_artisan" / "admissions",
            files_root=files,
            staging_root=staging,
            working_root=self.working_root,
            runtime_env=self.runtime_env,
            public_runtime_env=self.public_runtime_env,
            application_modules=self.application_modules,
            preserve_working=self.preserve_working,
            preserve_staging=self.preserve_staging,
            store_root=delta,
        )


@dataclass(frozen=True)
class WorkerExecutionContext:
    """Local paths and runtime context serialized into a worker.

    ``store_root`` is None, so that the worker cannot reach the store, unless its
    unit is a curator that reads a view of the store.
    ``public_runtime_env`` has the same meaning as on ``AssignmentDispatch``.
    """

    admission_dir: Path
    carriers_root: Path
    output_staging_root: Path
    working_root: Path
    runtime_env: Mapping[str, str] = field(default_factory=dict, repr=False)
    public_runtime_env: tuple[str, ...] = ()
    application_modules: tuple[str, ...] = ()
    preserve_working: bool = False
    store_root: Path | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "application_modules",
            validate_application_modules(self.application_modules),
        )
        if self.store_root is not None:
            _require_absolute_path(self.store_root, "Store root")
        _require_absolute_path(self.admission_dir, "Admission directory")
        _require_absolute_path(self.carriers_root, "Carriers root")
        _require_absolute_path(self.output_staging_root, "Output staging root")
        _require_absolute_path(self.working_root, "Worker scratch")
        object.__setattr__(
            self, "runtime_env", freeze_runtime_injections(self.runtime_env)
        )
        validate_public_env(self.runtime_env, self.public_runtime_env)

    @classmethod
    def from_dispatch(
        cls, admitted: AdmittedAssignment, dispatch: AssignmentDispatch
    ) -> Self:
        """Build local execution paths for one admitted unit."""
        attempt = admitted.attempt
        return cls(
            admission_dir=(
                dispatch.admissions_root
                / attempt.assignment.assignment_id
                / str(attempt.generation)
            ),
            carriers_root=dispatch.files_root,
            output_staging_root=dispatch.staging_root,
            working_root=dispatch.working_root,
            runtime_env=dispatch.runtime_env,
            public_runtime_env=dispatch.public_runtime_env,
            application_modules=dispatch.application_modules,
            preserve_working=dispatch.preserve_working,
            store_root=(
                dispatch.store_root
                if store_access(admitted.plan.definition) == "view"
                else None
            ),
        )
