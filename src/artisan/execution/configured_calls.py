"""Invoke configured creators with software handed down by the command owner."""

from __future__ import annotations

import hashlib
import json
import sys
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import local
from typing import Any

from pydantic import BaseModel

from artisan.composites.base.called_operations import (
    CalledOperation,
    capture_called_operations,
    environment_key,
    request_parameters,
)
from artisan.composites.base.compiled import CompiledPlan
from artisan.composites.base.compiler import Definition, compile_definition
from artisan.composites.base.snapshots import execution_contract, invocation_policy
from artisan.execution.compute.native_routing import native_router
from artisan.execution.compute.prepared import CommandEnvironment, PreparedExecuteRouter
from artisan.execution.environments.observed_worker import (
    observe_current_worker,
)
from artisan.execution.runtime_compatibility import verify_runtime_compatibility
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.execution.called_operations import ConfiguredCallScope
from artisan.utils.command_supervisor import configured_call_context
from artisan.utils.external_tools import _ContainerCommandEnvironment


class _NativeBinding(local):
    scope: ConfiguredCallScope | None = None


_native_binding = _NativeBinding()


@dataclass(frozen=True)
class ConfiguredCommandEnvironment:
    """Add an inert handoff to an existing managed command environment."""

    environment: CommandEnvironment
    scope: ConfiguredCallScope
    scratch: Path

    def __getattr__(self, name: str) -> Any:
        return getattr(self.environment, name)

    def write_call_handoff(self) -> dict[str, Any]:
        """Write this launch's private scope and return its supervisor reference."""
        root = self.scratch
        root.mkdir(parents=True, exist_ok=True)
        data = json.dumps(
            self.scope.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
        ).encode()
        with NamedTemporaryFile(
            dir=root,
            prefix="configured-calls-",
            suffix=".json",
            delete=False,
        ) as stream:
            stream.write(data)
            path = Path(stream.name).absolute()
        return {
            "path": str(path),
            "sha256": hashlib.sha256(data).hexdigest(),
            "size": len(data),
        }

    def wrap_command(self, command: list[str], cwd: str | None = None) -> list[str]:
        return self.environment.wrap_command(command, cwd)

    def prepare_container_argv(
        self, command: list[str], cwd: str | None
    ) -> tuple[list[str], list[str] | None]:
        """Preserve exact Docker ownership through the configured wrapper."""
        if isinstance(self.environment, _ContainerCommandEnvironment):
            return self.environment.prepare_container_argv(command, cwd)
        return self.wrap_command(command, cwd), None

    def prepare_env(self) -> dict[str, str]:
        return self.environment.prepare_env()


@contextmanager
def configured_calls(scope: ConfiguredCallScope) -> Iterator[None]:
    """Bind native phases to the same selection delivered to their commands."""
    current = _native_binding.scope
    if current is not None:
        if current != scope:
            msg = "Cannot change the active configured operation selection"
            raise ValueError(msg)
        yield
        return
    _native_binding.scope = scope
    try:
        yield
    finally:
        _native_binding.scope = None


def current_call_scope() -> ConfiguredCallScope | None:
    """Use a bound scope or retrieve one from the authenticated native owner."""
    if scope := _native_binding.scope:
        return scope
    reference = configured_call_context()
    if reference is None:
        return None
    if set(reference) != {"path", "sha256", "size"}:
        msg = "Invalid configured call handoff"
        raise ValueError(msg)
    path = Path(reference["path"])
    if not path.is_absolute() or path.stat().st_size != reference["size"]:
        msg = "Configured call handoff is missing or changed"
        raise ValueError(msg)
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != reference["sha256"]:
        msg = "Configured call handoff content changed"
        raise ValueError(msg)
    return ConfiguredCallScope.model_validate_json(data)


def compile_configured_call(
    scope: ConfiguredCallScope,
    definition: Definition,
    key: str,
    params: Mapping[str, object] | BaseModel | None,
) -> CompiledPlan:
    """Validate trusted code and real parameters before invoking authored phases."""
    if not issubclass(definition, OperationDefinition):
        msg = "Configured calls require creator operation classes"
        raise TypeError(msg)
    matches = [item for item in scope.operations if item.contract.key == key]
    if not matches:
        msg = f"Unknown configured operation key {key!r}"
        raise ValueError(msg)
    selected = matches[0]
    captured = capture_called_operations(
        {
            key: CalledOperation(
                definition, json.loads(selected.contract.fixed_params_json)
            )
        }
    )[0]
    if (
        captured.contract != selected.contract
        or environment_key(captured.definition, captured.environment)
        != selected.environment_key
    ):
        msg = "Configured operation definition or software contract changed"
        raise ValueError(msg)
    if Path(sys.prefix).resolve() != scope.caller_prefix.resolve():
        msg = "Configured call is running in a different Python environment"
        raise ValueError(msg)
    verify_runtime_compatibility(scope.caller_compatibility)
    plan = compile_definition(definition, params=request_parameters(captured, params))
    instance = plan.instantiate()
    assert isinstance(instance, OperationDefinition)
    if (
        execution_contract(instance) != selected.contract.execution
        or invocation_policy(instance) != selected.contract.policy
        or instance.environment != captured.environment
    ):
        msg = "Request parameters changed the configured execution contract"
        raise ValueError(msg)
    return plan


def configured_router(scope: ConfiguredCallScope, key: str) -> PreparedExecuteRouter:
    """Reuse the selected native target without any software lookup."""
    selected = next(item for item in scope.operations if item.contract.key == key)
    target = selected.target or scope.caller_target
    child = scope
    if target is not None:
        compatibility = target.compatibility
        if compatibility is not None:
            child = scope.model_copy(
                update={
                    "caller_prefix": target.prefix,
                    "caller_target": target,
                    "caller_compatibility": compatibility,
                }
            )
    observed = None
    if target is None and selected.contract.execution.mode != "native":
        observed = observe_current_worker(
            tuple(item.name for item in scope.caller_compatibility.packages)
        )
    return native_router(
        observed or target,
        pixi=scope.pixi,
        system_env=scope.system_env,
        runtime_env=scope.runtime_env,
        witness=scope.witness,
        gpu=scope.gpu,
        native_scope=scope,
        command_scope=child,
    )
