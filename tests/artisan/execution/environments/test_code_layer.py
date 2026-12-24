"""Local packages run over shared dependencies that no layer ever changes."""

from __future__ import annotations

import os
import platform
import subprocess
import sys
from pathlib import Path

import pytest
from fixtures.wheels import write_wheel

from artisan.execution.environments import _wheel_builder, code_layer
from artisan.execution.environments.code_layer import _copy_launchers, create_code_layer
from artisan.execution.environments.native_target import native_executable
from artisan.execution.environments.pixi import native_platform
from artisan.execution.environments.preparation_lock import preparation_lock
from artisan.orchestration.runners import LocalRunner

PREFIX = Path(sys.prefix)

requires_conda_prefix = pytest.mark.skipif(
    sys.platform != "linux"
    or platform.machine() != "x86_64"
    or not (PREFIX / "conda-meta").is_dir(),
    reason="Layers are built over an installed Linux x86-64 Pixi environment",
)


def _layer(root: Path, value: int = 1) -> Path:
    root.mkdir()
    wheel = write_wheel(
        root / "probe-0.1.0-py3-none-any.whl",
        extra_files={
            "probe/__init__.py": f"VALUE = {value}\ndef main():\n    print(VALUE)\n".encode()
        },
    )
    builder = _wheel_builder.prepare_wheel_builder(
        LocalRunner().cache_root, native_platform()
    )
    layer = root / "layer"
    with preparation_lock(layer) as lock:
        create_code_layer(
            layer,
            prefix=PREFIX,
            wheels=(wheel,),
            package_names=("probe",),
            builder_python=native_executable(builder, "python"),
            preparation_lock=lock,
        )
    return layer


def _run(*command: str | Path) -> str:
    return subprocess.check_output(
        [*map(str, command)], text=True, timeout=60, env={"PATH": "/usr/bin:/bin"}
    ).strip()


def _installed_files() -> set[str]:
    return {
        os.path.join(directory, name)
        for directory, _, names in os.walk(PREFIX)
        for name in names
        if not name.endswith(".pyc")
    }


@requires_conda_prefix
def test_layers_share_an_unchanged_prefix_and_keep_their_own_code(
    tmp_path: Path,
) -> None:
    before = _installed_files()
    first, second = _layer(tmp_path / "a", 1), _layer(tmp_path / "b", 2)
    program = "import probe, pytest, sys; print(probe.VALUE, sys.prefix)"

    assert _run(first / "bin/python", "-I", "-c", program) == f"1 {PREFIX}"
    assert _run(second / "bin/python", "-I", "-c", program) == f"2 {PREFIX}"
    assert _run(first / "bin/ProbeCLI") == "1"
    assert _installed_files() == before


@requires_conda_prefix
def test_dependency_program_imports_local_package(tmp_path: Path) -> None:
    layer = _layer(tmp_path / "a")
    module = tmp_path / "test_probe.py"
    module.write_text("import probe\ndef test_value():\n    assert probe.VALUE == 1\n")

    output = _run(layer / "bin/pytest", "-q", "-p", "no:cacheprovider", module)

    assert "1 passed" in output


@requires_conda_prefix
def test_ignored_startup_file_fails_preparation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(code_layer, "LAYER_STARTUP", "")
    with pytest.raises(ValueError, match="does not use its dependency prefix"):
        _layer(tmp_path / "a")


def test_copy_launchers_selects_only_dependency_python_programs(
    tmp_path: Path,
) -> None:
    prefix, layer = tmp_path / "prefix", tmp_path / "layer"
    for root in (prefix, layer):
        (root / "bin").mkdir(parents=True)
    python = prefix / "bin/python3.12"
    launchers = {
        "direct": f"#!{python}\nimport tool\n",
        "indirect": f"#!/bin/sh\n'''exec' \"{python}\" \"$0\" \"$@\" #'''\nimport tool\n",
        "own": f"#!{python}\nimport dependency\n",
        "shell": "#!/bin/sh\necho hello\n",
        "documented": f"#!/bin/sh\n\n# usage\n# calls {python}\n",
    }
    for name, text in launchers.items():
        (prefix / "bin" / name).write_text(text)
    (prefix / "bin/binary").write_bytes(b"\x7fELF" + str(python).encode())
    (layer / "bin/own").write_text("local package program")

    _copy_launchers(prefix, layer)

    copied = {path.name: path.read_text() for path in (layer / "bin").iterdir()}
    assert copied == {
        "direct": launchers["direct"].replace(str(prefix), str(layer)),
        "indirect": launchers["indirect"].replace(str(prefix), str(layer)),
        "own": "local package program",
    }
    assert os.access(layer / "bin/direct", os.X_OK)
