"""Pytest configuration and shared fixtures."""

from __future__ import annotations

import os
import socket
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import dotenv
import pytest
from fixtures.docker_runtime import (
    DockerPreparationError,
    DockerRuntime,
    DockerUnavailable,
    prepare_docker_runtime,
)

if TYPE_CHECKING:
    from xdist.workermanage import WorkerController

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
dotenv.load_dotenv(_ROOT / ".env")
os.environ.setdefault("ARTISAN_CACHE_ROOT", str(_ROOT / ".pixi/test-environments"))


_DOCKER_SOCKET_CANDIDATES: tuple[str, ...] = (
    os.path.expanduser("~/.docker/run/docker.sock"),
    "/var/run/docker.sock",
    os.path.expanduser("~/.colima/default/docker.sock"),
    os.path.expanduser("~/.orbstack/run/docker.sock"),
)


def _probe_docker_socket() -> str | None:
    """Return the path of a reachable Docker UNIX socket, or None."""
    docker_host = os.environ.get("DOCKER_HOST", "")
    candidates: list[str] = []
    if docker_host.startswith("unix://"):
        candidates.append(docker_host.removeprefix("unix://"))
    candidates.extend(_DOCKER_SOCKET_CANDIDATES)

    for path in candidates:
        if not os.path.exists(path):
            continue
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.settimeout(1.0)
            sock.connect(path)
            return path
        except OSError:
            continue
        finally:
            sock.close()
    return None


def pytest_addoption(parser: pytest.Parser) -> None:
    """Allow release checks to require external test resources."""
    parser.addoption(
        "--require-docker",
        action="store_true",
        help="Require a local Docker engine and prepare its test image before collection.",
    )


_DOCKER_RUNTIME = pytest.StashKey[DockerRuntime]()


def pytest_configure(config: pytest.Config) -> None:
    """Prepare required Docker resources once, before any tests are collected."""
    if config.getoption("--collect-only") or not config.getoption("--require-docker"):
        return
    workerinput = getattr(config, "workerinput", {})
    if "artisan_docker_runtime" in workerinput:
        config.stash[_DOCKER_RUNTIME] = DockerRuntime(
            **workerinput["artisan_docker_runtime"]
        )
        return
    try:
        config.stash[_DOCKER_RUNTIME] = prepare_docker_runtime()
    except (DockerUnavailable, DockerPreparationError) as exc:
        msg = f"Docker tests are required: {exc}"
        raise pytest.UsageError(msg) from exc


@pytest.hookimpl(optionalhook=True)
def pytest_configure_node(node: WorkerController) -> None:
    """Share the prepared immutable image and engine with xdist workers."""
    runtime = node.config.stash.get(_DOCKER_RUNTIME, None)
    if runtime is not None:
        node.workerinput["artisan_docker_runtime"] = {
            "endpoint": runtime.endpoint,
            "image_id": runtime.image_id,
        }


@pytest.fixture
def docker_image(pytestconfig: pytest.Config, monkeypatch: pytest.MonkeyPatch) -> str:
    """Provide the prepared image on one explicitly selected local Docker engine."""
    runtime = pytestconfig.stash.get(_DOCKER_RUNTIME, None)
    if runtime is None:
        try:
            runtime = prepare_docker_runtime()
        except DockerUnavailable as exc:
            if pytestconfig.getoption("--require-docker"):
                pytest.fail(f"Docker tests are required: {exc}", pytrace=False)
            pytest.skip(f"Docker tests unavailable: {exc}")
        except DockerPreparationError as exc:
            pytest.fail(f"Docker test image preparation failed: {exc}", pytrace=False)
        pytestconfig.stash[_DOCKER_RUNTIME] = runtime
    monkeypatch.setenv("DOCKER_HOST", runtime.endpoint)
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)
    return runtime.image_id


def pytest_collection_modifyitems(
    config: pytest.Config,
    items: list[pytest.Item],
) -> None:
    """Auto-apply resource markers to Docker-backed tests."""
    for item in items:
        fixtures = getattr(item, "fixturenames", ())
        if "docker_image" in fixtures:
            item.add_marker(pytest.mark.docker)


@pytest.fixture(autouse=True)
def isolate_optional_artifact_types(
    request: pytest.FixtureRequest,
) -> Iterator[None]:
    """Keep optional imports during collection out of unrelated store schemas."""
    if "external_artifact_types" in request.fixturenames:
        yield
        return
    from artisan.schemas import ArtifactTypeDef, ArtifactTypes

    optional = {"external_files", "model_weights"}
    with pytest.MonkeyPatch.context() as patch:
        for owner in (ArtifactTypeDef, ArtifactTypes):
            patch.setattr(
                owner,
                "_registry",
                {
                    key: value
                    for key, value in owner._registry.items()
                    if key not in optional
                },
            )
        for key in optional:
            patch.delattr(ArtifactTypes, key.upper(), raising=False)
        yield


@pytest.fixture
def external_artifact_types() -> Iterator[None]:
    """Select optional external schemas explicitly for one feature test."""
    from artisan.schemas import ArtifactTypeDef, ArtifactTypes
    from artisan.schemas.external_artifacts import (
        ExternalFilesTypeDef,
        ModelWeightsTypeDef,
    )

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(ArtifactTypeDef, "_registry", dict(ArtifactTypeDef._registry))
        patch.setattr(ArtifactTypes, "_registry", dict(ArtifactTypes._registry))
        for definition in (ExternalFilesTypeDef, ModelWeightsTypeDef):
            ArtifactTypeDef._registry[definition.key] = definition
            ArtifactTypes._registry[definition.key] = definition.key
            patch.setattr(
                ArtifactTypes, definition.key.upper(), definition.key, raising=False
            )
        yield
