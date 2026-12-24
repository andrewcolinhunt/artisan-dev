"""Local packages run over shared dependencies that no layer ever changes."""

from __future__ import annotations

import json
import os
import platform
import subprocess
import sys
from pathlib import Path

import pytest
from fixtures.wheels import write_wheel

from artisan.execution.environments import _wheel_builder, code_layer
from artisan.execution.environments.code_layer import _link_programs, create_code_layer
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


def _layer(
    root: Path, value: int = 1, *, extra_files: dict[str, bytes] | None = None
) -> Path:
    root.mkdir()
    wheel = write_wheel(
        root / "probe-0.1.0-py3-none-any.whl",
        extra_files={
            "probe/__init__.py": f"VALUE = {value}\ndef main():\n    print(VALUE)\n".encode(),
            **(extra_files or {}),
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


@requires_conda_prefix
def test_local_package_that_would_hide_dependency_modules_is_rejected(
    tmp_path: Path,
) -> None:
    with pytest.raises(ValueError, match="both provide packaging"):
        _layer(tmp_path / "a", extra_files={"packaging/extra.py": b""})


def test_layer_starts_only_python_programs_of_the_dependencies(tmp_path: Path) -> None:
    prefix, layer = tmp_path / "prefix", tmp_path / "layer"
    for root in (prefix, layer):
        (root / "bin").mkdir(parents=True)
    python = prefix / "bin/python"
    programs = {
        "direct": f"#!{python}3.12\nimport tool\n",
        "indirect": f"#!/bin/sh\n'''exec' \"{python}\" \"$0\" \"$@\" #'''\nimport tool\n",
        "own": f"#!{python}\nimport dependency\n",
        "shell": "#!/bin/sh\necho hello\n",
        "caller": f'#!/bin/sh\nexec "{python}" -m tool "$@"\n',
    }
    for name, text in programs.items():
        (prefix / "bin" / name).write_text(text)
    (prefix / "bin/binary").write_bytes(b"\x7fELF" + str(python).encode())
    (layer / "bin/own").write_text("local package program")

    _link_programs(prefix, layer)

    started = {path.name for path in (layer / "bin").iterdir()}
    assert started == {"direct", "indirect", "own"}
    assert (layer / "bin/own").read_text() == "local package program"


@pytest.mark.parametrize("start", [(), ("python",), ("python", "-I")])
def test_dependency_program_runs_where_it_is_installed(
    tmp_path: Path, start: tuple[str, ...]
) -> None:
    prefix, layer = tmp_path / "shared prefix", tmp_path / "layer's own"
    for root in (prefix, layer):
        (root / "bin").mkdir(parents=True)
        (root / "bin/python").symlink_to(sys.executable)
    program, python = prefix / "bin/tool", layer / "bin/python"
    program.write_text(
        f"#!/bin/sh\n'''exec' \"{prefix / 'bin/python'}\" \"$0\" \"$@\"\n'''\n"
        "import json, sys\n"
        "print(json.dumps([sys.executable, __file__, sys.path[0], *sys.argv]))\n"
    )
    _link_programs(prefix, layer)

    interpreter = (python, *start[1:]) if start else ()
    output = _run(*interpreter, layer / "bin/tool", "a b", "c")
    executable, file, search_path, *arguments = json.loads(output)

    assert executable == str(python)
    assert (search_path == str(program.parent)) == ("-I" not in start)
    assert [file, *arguments] == [str(program), str(program), "a b", "c"]
