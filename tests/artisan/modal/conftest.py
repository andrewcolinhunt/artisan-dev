"""Synthetic canonical image bindings and mocked transfer volumes for Modal unit tests."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import ModuleType

import pytest
from fixtures.modal_test_volume import InMemoryVolume  # noqa: F401


@pytest.fixture(autouse=True)
def _isolate_modal_credentials(
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Prevent offline Modal tests from reading live cloud credentials."""
    if request.node.get_closest_marker("modal") is not None:
        return
    monkeypatch.delenv("MODAL_TOKEN_ID", raising=False)
    monkeypatch.delenv("MODAL_TOKEN_SECRET", raising=False)
    monkeypatch.delenv("MODAL_PROFILE", raising=False)
    monkeypatch.setenv("MODAL_CONFIG_PATH", str(tmp_path / "no-modal.toml"))


from artisan.execution.environments.source import (
    capture_environment_source,
    read_environment_inputs,
)
from artisan.modal import transport, unit_worker
from artisan.modal.bindings import (
    ImageEnvironment,
    ImageLayout,
    ImageStartup,
    ModalFunctionRuntime,
    ModalRuntimePayload,
    PreparedModalImage,
)
from artisan.modal.preparation import BASE_IMAGE
from artisan.modal.transport import ModalCall
from artisan.orchestration.runner_api import (
    AssignmentAttempt,
    AssignmentReplyContext,
    Environment,
    LocalLauncherIdentity,
    PreparedNativeEnvironment,
    RuntimeCompatibility,
    WorkerTransportHeader,
)


@pytest.fixture
def prepared(tmp_path: Path) -> tuple[PreparedModalImage, Environment, Environment]:
    manifest = tmp_path / "pixi.toml"
    manifest.write_text(
        '[workspace]\nname="example"\nplatforms=["linux-64"]\n[environments]\nworker=[]\ntool=[]\nother=[]\n'
    )
    lock = tmp_path / "pixi.lock"
    lock.write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {
                    name: {"packages": {"linux-64": []}}
                    for name in ("worker", "tool", "other")
                },
                "packages": [],
            }
        )
    )
    environments = tuple(
        sorted(
            (
                ImageEnvironment(
                    source=capture_environment_source(
                        read_environment_inputs(
                            Environment.from_pixi(manifest, name=name),
                            platform="linux-64",
                        )
                    ).source,
                    is_worker=(name == "worker"),
                )
                for name in ("worker", "tool")
            ),
            key=lambda item: item.source.digest,
        )
    )
    worker = next(item for item in environments if item.source.name == "worker")
    layout = ImageLayout(
        worker_source=worker.source.digest,
        environments=environments,
        worker_entrypoint_sha256="f" * 64,
    )
    compatibility = RuntimeCompatibility.model_validate(
        {
            "python_implementation": "CPython",
            "python_version": "3.12.12",
            "cache_tag": "cpython-312",
            "packages": [
                {
                    "name": name,
                    "version": "1",
                }
                for name in (
                    "cloudpickle",
                    "dexterity-artisan",
                    "pydantic",
                    "pydantic-core",
                )
            ],
        }
    )
    targets = tuple(
        PreparedNativeEnvironment.model_validate(
            {
                "source": item.source,
                "platform": "linux-64",
                "workspace": item.workspace,
                "prefix": item.prefix,
                "compatibility": compatibility if item == worker else None,
            }
        )
        for item in environments
    )
    startup = ImageStartup(
        layout=layout,
        activation_sha256=hashlib.sha256(layout.activation_config()).hexdigest(),
        targets=targets,
        launcher=LocalLauncherIdentity("pixi 0.83.0", ("glibc", "2.36")),
        runtime=ModalRuntimePayload(sdk_version="1.4.1"),
    )
    binding = PreparedModalImage(
        image_id="im-example",
        base_image=BASE_IMAGE,
        recipe_sha256="e" * 64,
        startup=startup,
    )
    return (
        binding,
        Environment.from_pixi(manifest, name="worker"),
        Environment.from_pixi(manifest, name="tool"),
    )


@pytest.fixture
def modal_call(
    prepared: tuple[PreparedModalImage, Environment, Environment],
) -> ModalCall:
    image, _, _ = prepared
    payload = b"opaque assignment call"
    header = WorkerTransportHeader(
        compatibility=image.startup.worker.compatibility,
        payload_sha256=hashlib.sha256(payload).hexdigest(),
    )
    attempt = AssignmentAttempt.model_validate(
        {
            "assignment": {"step_run_id": "1" * 32, "unit_index": 0},
            "attempt": 0,
            "generation": 0,
            "recipe_digest": "2" * 32,
            "software_digest": "3" * 64,
            "input_context_digest": "4" * 32,
        }
    )
    context = AssignmentReplyContext(
        attempt=attempt,
        payload_sha256=header.payload_sha256,
        sensitive_values=(),
    )
    return ModalCall(
        function=ModalFunctionRuntime(
            image_id="im-qualified",
            milli_cpu=1000,
            memory_mb=1024,
            gpu_count=0,
            gpu_type="",
            max_inputs=1,
            timeout_seconds=60,
        ),
        runtime=image.startup.runtime,
        header=header,
        payload=payload,
        reply_context=context.model_dump_json().encode(),
    )


@pytest.fixture
def unit_runtime(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    monkeypatch.setattr(transport, "WORKING_ROOT", tmp_path / "modal-calls")
    return unit_worker
