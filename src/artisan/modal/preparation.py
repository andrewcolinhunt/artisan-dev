"""Explicit canonical image construction and measured startup for Modal workers."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from artisan.modal._worker_entrypoint import CONFIG, ENTRYPOINT
from artisan.modal.bindings import (
    LAYOUT_FILE,
    PIXI,
    ImageEnvironment,
    ImageLayout,
    ImageStartup,
    PreparedModalImage,
)
from artisan.orchestration.runner_api import (
    ContainerBuildInputs,
    Environment,
    PreparedCommandWitness,
    capture_container_inputs,
    prepare_command_witness,
    verify_container_source,
    write_container_payload,
    write_worker_code_payload,
    write_worker_deps_payload,
)
from artisan.schemas.execution.prepared_environment import NATIVE_BINDING_FILENAME

if TYPE_CHECKING:
    import modal

BASE_IMAGE = (
    "python:3.12.12-bookworm@"
    "sha256:c0abd0758831ad99b7a29e0c1a875da9c4abb9a2e3f21e2eeb585dbcadfb6cd0"
)
INPUT_ROOT = Path("/opt/artisan/image-inputs")
INSTALL_PROGRAM = '''"""Install only captured canonical image inputs at their final paths."""
import json
import subprocess
import sys
import tarfile
from pathlib import Path

root = Path(sys.argv[1])
recipe = json.loads((root / "install.json").read_text())
for name in recipe["archives"]:
    with tarfile.open(root / name) as archive:
        archive.extractall("/", filter="data")
for command in recipe["commands"]:
    subprocess.run(command, check=True)
'''


@dataclass(frozen=True)
class _StagedLayers:
    """Normalized host staging paths for layered Modal image construction."""

    tool_dirs: tuple[tuple[str, Path], ...]
    worker_deps_dir: Path
    worker_code_dir: Path | None
    worker_binding_file: Path | None
    layout_file: Path
    witness_file: Path
    entrypoint_file: Path
    activation_file: Path
    recipe_digest: str


def _require_sdk(*, configure_builder: bool = False) -> None:
    import modal

    if modal.__version__ != "1.4.1":
        message = "Modal preparation requires SDK 1.4.1"
        raise ValueError(message)
    configured = os.environ.get("MODAL_IMAGE_BUILDER_VERSION")
    if configured not in (None, "2025.06"):
        message = "Modal preparation requires image builder 2025.06"
        raise ValueError(message)
    if configure_builder:
        os.environ["MODAL_IMAGE_BUILDER_VERSION"] = "2025.06"


def _write_layer_dir(
    layer_dir: Path,
    archives: Sequence[tuple[str, Path]],
    commands: tuple[tuple[str, ...], ...],
) -> bytes:
    layer_dir.mkdir(parents=True, exist_ok=False)
    layer_dir.chmod(0o755)
    archive_names: list[str] = []
    for name, source_path in archives:
        destination = layer_dir / name
        source_path.replace(destination)
        destination.chmod(0o644)
        archive_names.append(name)
    recipe = {"archives": archive_names, "commands": [list(cmd) for cmd in commands]}
    encoded = json.dumps(recipe, sort_keys=True, separators=(",", ":")).encode()
    install_json = layer_dir / "install.json"
    install_json.write_bytes(encoded)
    install_json.chmod(0o644)
    install_py = layer_dir / "install.py"
    install_py.write_text(INSTALL_PROGRAM)
    install_py.chmod(0o644)
    return encoded


def _capture(
    worker: Environment,
    tools: Sequence[Environment],
    directory: Path,
    cache_root: Path,
    witness: PreparedCommandWitness,
) -> tuple[ImageLayout, tuple[tuple[Environment, ContainerBuildInputs, Path], ...]]:
    captured: list[tuple[Environment, ContainerBuildInputs, Path]] = []
    declarations: list[Environment] = []
    for declaration in (worker, *tools):
        if declaration not in declarations:
            declarations.append(declaration)
    for declaration in declarations:
        context = directory / str(len(captured))
        context.mkdir()
        inputs = capture_container_inputs(declaration, context, cache_root=cache_root)
        captured.append((declaration, inputs, context))
    worker_digest = captured[0][1].captured.source.digest
    sources = {inputs.captured.source.digest: inputs for _, inputs, _ in captured}
    layout = ImageLayout(
        worker_source=worker_digest,
        environments=tuple(
            ImageEnvironment(
                source=inputs.captured.source,
                wheels=inputs.wheels,
                is_worker=(digest == worker_digest),
            )
            for digest, inputs in sorted(sources.items())
        ),
        pixi_sha256=captured[0][1].pixi_sha256,
        worker_entrypoint_sha256=hashlib.sha256(
            Path(__file__).with_name("_worker_entrypoint.py").read_bytes()
        ).hexdigest(),
        witness=witness.model_copy(
            update={"executable": Path("/opt/artisan/command-witness")}
        ),
    )
    if any(inputs.pixi_sha256 != layout.pixi_sha256 for _, inputs, _ in captured):
        message = "Pixi changed while capturing image requirements"
        raise ValueError(message)
    return layout, tuple(captured)


def _stage_layers(
    directory: Path,
    layout: ImageLayout,
    captures: tuple[tuple[Environment, ContainerBuildInputs, Path], ...],
    witness: PreparedCommandWitness,
) -> _StagedLayers:
    by_source = {
        inputs.captured.source.digest: (inputs, context)
        for _, inputs, context in captures
    }
    recipe_parts: list[bytes] = [INSTALL_PROGRAM.encode()]
    tool_dirs: list[tuple[str, Path]] = []
    for environment in layout.environments:
        if environment.is_worker:
            continue
        inputs, context = by_source[environment.source.digest]
        commands = write_container_payload(
            inputs, context, workspace=environment.workspace
        )
        tool_dir = directory / "tools" / environment.source.digest
        encoded = _write_layer_dir(
            tool_dir, [("payload.tar.xz", context / "payload.tar.xz")], commands
        )
        recipe_parts.append(encoded)
        tool_dirs.append((environment.source.digest, tool_dir))

    worker_env = layout.worker
    worker_inputs, worker_context = by_source[worker_env.source.digest]
    deps_commands = write_worker_deps_payload(
        worker_inputs, worker_context, workspace=worker_env.workspace
    )
    worker_deps_dir = directory / "worker-deps"
    deps_encoded = _write_layer_dir(
        worker_deps_dir,
        [("worker-deps.tar.xz", worker_context / "worker-deps.tar.xz")],
        deps_commands,
    )
    recipe_parts.append(deps_encoded)

    code_commands = write_worker_code_payload(
        worker_inputs, worker_context, workspace=worker_env.workspace
    )
    worker_code_dir: Path | None = None
    worker_binding_file: Path | None = None
    if code_commands:
        worker_code_dir = directory / "worker-code"
        code_encoded = _write_layer_dir(
            worker_code_dir,
            [("worker-code.tar.xz", worker_context / "worker-code.tar.xz")],
            code_commands,
        )
        recipe_parts.append(code_encoded)
    else:
        worker_binding_file = worker_context / NATIVE_BINDING_FILENAME
        worker_binding_file.chmod(0o644)
        recipe_parts.append(b"worker-code:fast-path")

    runtime_dir = directory / "runtime"
    runtime_dir.mkdir(mode=0o755)
    runtime_dir.chmod(0o755)
    layout_file = runtime_dir / "layout.json"
    layout_file.write_text(layout.model_dump_json())
    layout_file.chmod(0o644)
    witness_file = runtime_dir / "command-witness"
    shutil.copyfile(witness.executable, witness_file)
    witness_file.chmod(0o555)
    entrypoint = Path(__file__).with_name("_worker_entrypoint.py").read_bytes()
    if hashlib.sha256(entrypoint).hexdigest() != layout.worker_entrypoint_sha256:
        msg = "Worker startup resource changed during preparation"
        raise ValueError(msg)
    entrypoint_file = runtime_dir / ENTRYPOINT.name
    entrypoint_file.write_bytes(entrypoint)
    entrypoint_file.chmod(0o644)
    activation = layout.activation_config()
    activation_file = runtime_dir / CONFIG.name
    activation_file.write_bytes(activation)
    activation_file.chmod(0o644)
    recipe_parts.extend((entrypoint, activation))
    recipe_digest = hashlib.sha256(b"\0".join(recipe_parts)).hexdigest()
    return _StagedLayers(
        tool_dirs=tuple(tool_dirs),
        worker_deps_dir=worker_deps_dir,
        worker_code_dir=worker_code_dir,
        worker_binding_file=worker_binding_file,
        layout_file=layout_file,
        witness_file=witness_file,
        entrypoint_file=entrypoint_file,
        activation_file=activation_file,
        recipe_digest=recipe_digest,
    )


def _run_layer_installer(image: modal.Image, remote_root: Path) -> modal.Image:
    return image.run_function(
        subprocess.run,
        args=(
            [
                "/usr/local/bin/python",
                str(remote_root / "install.py"),
                str(remote_root),
            ],
        ),
        kwargs={"check": True},
        cpu=2,
        memory=4096,
        timeout=900,
        include_source=False,
    )


def _image(
    layout: ImageLayout,
    staged: _StagedLayers,
    pixi: Path,
    base_image: str,
) -> modal.Image:
    import modal

    pixi.chmod(0o755)
    image = modal.Image.from_registry(base_image).add_local_file(
        pixi, str(PIXI), copy=True
    )
    for digest, tool_dir in staged.tool_dirs:
        tool_root = INPUT_ROOT / "tools" / digest
        image = image.add_local_dir(tool_dir, str(tool_root), copy=True)
        image = _run_layer_installer(image, tool_root)

    deps_root = INPUT_ROOT / "worker-deps"
    image = image.add_local_dir(staged.worker_deps_dir, str(deps_root), copy=True)
    image = _run_layer_installer(image, deps_root)

    if staged.worker_code_dir is not None:
        code_root = INPUT_ROOT / "worker-code"
        image = image.add_local_dir(staged.worker_code_dir, str(code_root), copy=True)
        image = _run_layer_installer(image, code_root)
    else:
        assert staged.worker_binding_file is not None
        image = image.add_local_file(
            staged.worker_binding_file,
            str(layout.worker.workspace / NATIVE_BINDING_FILENAME),
            copy=True,
        )

    image = (
        image.add_local_file(staged.layout_file, str(LAYOUT_FILE), copy=True)
        .add_local_file(staged.witness_file, "/opt/artisan/command-witness", copy=True)
        .add_local_file(staged.entrypoint_file, str(ENTRYPOINT), copy=True)
        .add_local_file(staged.activation_file, str(CONFIG), copy=True)
    )
    image = image.entrypoint(
        ["/usr/local/bin/python", "-I", "-B", "-S", str(ENTRYPOINT), str(CONFIG)]
    )
    return image.env(
        {
            "PATH": str(layout.worker.prefix / "bin") + ":/usr/local/bin:/usr/bin:/bin",
            "PYTHONDONTWRITEBYTECODE": "1",
        }
    )


def prepare_image(
    worker: Environment,
    tools: Sequence[Environment],
    *,
    package_names: tuple[str, ...],
    cache_root: Path,
    base_image: str = BASE_IMAGE,
    environment_name: str | None = None,
) -> PreparedModalImage:
    """Package runner-collected requirements and measure an ephemeral startup.

    This internal image stage does not deploy a persistent assignment endpoint.
    Package names come from the trusted core collector, never a second authored
    dependency list. The caller must compare selected controller payloads against
    the measured worker compatibility before admitting any live calls.
    """
    import modal

    from artisan.modal.worker import startup

    _require_sdk(configure_builder=True)
    if re.fullmatch(r".+@sha256:[0-9a-f]{64}", base_image) is None:
        message = "Modal base image must use an immutable registry digest"
        raise ValueError(message)
    cache_root.mkdir(parents=True, exist_ok=True)
    witness = prepare_command_witness(cache_root)
    with tempfile.TemporaryDirectory(
        prefix="modal-image-", dir=cache_root
    ) as temporary:
        directory = Path(temporary)
        layout, captures = _capture(worker, tools, directory, cache_root, witness)
        staged = _stage_layers(directory, layout, captures, witness)
        image = _image(layout, staged, captures[0][2] / "pixi", base_image)
        app = modal.App()
        describe = app.function(
            image=image,
            cpu=1,
            memory=1024,
            max_containers=1,
            retries=0,
            timeout=60,
            startup_timeout=300,
            include_source=False,
        )(startup)
        with app.run(environment_name=environment_name):
            measured = ImageStartup.model_validate_json(describe.remote(package_names))
            if measured.layout != layout:
                message = "Modal startup differs from the requested canonical image"
                raise ValueError(message)
            result = PreparedModalImage(
                image_id=image.object_id,
                base_image=base_image,
                recipe_sha256=staged.recipe_digest,
                startup=measured,
            )
        for declaration, inputs, _ in captures:
            verify_container_source(declaration, inputs.captured.source)
        return result
