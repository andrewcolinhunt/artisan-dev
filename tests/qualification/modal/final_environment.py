"""Owned named deployment for final qualification."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Iterator
from pathlib import Path
from uuid import uuid4

import modal
from final_apps import app_control, recorded_apps
from progress import Progress

from artisan.modal import ModalRunner
from artisan.modal._cls_workers import AssignmentWorker, CallbackWorker
from artisan.modal.bindings import PreparedModalImage
from artisan.modal.image_store import publish_image
from artisan.orchestration.runner_api import Environment, RunnerResources


def stop_application(app_id: str) -> dict[str, object]:
    """Stop only the recorded application and independently observe zero tasks."""
    registry = recorded_apps()
    asyncio.run(app_control(registry, "stop", app_id))
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        records = asyncio.run(app_control(registry, "list", app_id))
        if (
            len(records) == 1
            and records[0]["State"] == "stopped"
            and int(records[0]["Tasks"]) == 0
        ):
            return {"app_id": app_id, "state": "stopped", "tasks": 0}
        time.sleep(0.2)
    msg = "Exact application did not report stopped with zero tasks"
    raise RuntimeError(msg)


@contextlib.contextmanager
def named_runner(
    binding: PreparedModalImage,
    manifest: Path,
    cache: Path,
    resources: RunnerResources,
    report: dict[str, object],
    progress: Progress,
) -> Iterator[ModalRunner]:
    """Prepare one exact named Cls app; invocation uses normal provider lookup."""
    del resources
    name = "qualification-" + uuid4().hex[:16]
    app = modal.App(tags={"artisan_image_id": binding.image_id})
    cls_kwargs = {
        "image": modal.Image.from_id(binding.image_id),
        "gpu": None,
        "volumes": {},
        "max_containers": None,
        "retries": 0,
        "startup_timeout": 300,
        "scaledown_window": 60,
        "single_use_containers": False,
        "include_source": False,
    }
    app.cls(**cls_kwargs)(AssignmentWorker)
    app.cls(**cls_kwargs)(CallbackWorker)
    publish_image(binding, cache_root=cache)
    progress.update(phase="deploying", deployment=name)
    report["deployment"] = name
    failed = False
    try:
        app.deploy(name=name)
        assert app.app_id is not None
        report["worker_app_id"] = app.app_id
        progress.update(phase="deployed", worker_app_id=app.app_id)
        yield ModalRunner(
            Environment.from_pixi(manifest, name="worker"), name, cache_root=cache
        )
    except BaseException:
        failed = True
        raise
    finally:
        try:
            if app.app_id is None:
                msg = "Deployment ownership unresolved before an app ID was returned"
                raise RuntimeError(msg)
            report["worker_app_cleanup"] = stop_application(app.app_id)
            progress.update(worker_app_cleanup=report["worker_app_cleanup"])
        except Exception as error:
            report["worker_app_cleanup_error"] = type(error).__name__
            progress.failure("worker_app_cleanup_error", error)
            if not failed:
                raise
