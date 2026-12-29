"""Live activation capture, direct-launch parity, dynamic fallback, and tamper checks."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import yaml  # type: ignore[import-untyped]

from artisan.execution.callback_client import CALLBACK_SOCKET_ENV
from artisan.execution.compute.prepared import (
    CallbackCommandEnvironment,
    PreparedCommandEnvironment,
    PreparedExecuteRouter,
)
from artisan.execution.environments.native import (
    lookup_native_environment,
    prepare_native_environment,
)
from artisan.execution.environments.native_activation import (
    _MAX_STATIC_ENV_BYTES,
    NativeActivation,
    capture_native_activation,
    load_native_activation,
    load_static_activation_env,
    reject_activation_of_omitted_files,
    write_native_activation,
)
from artisan.execution.environments.native_target import (
    NATIVE_ACTIVATION_FILENAME,
    verify_native_environment,
)
from artisan.execution.environments.pixi import pixi_executable, run_pixi
from artisan.execution.environments.source import (
    capture_environment_source,
    read_environment_inputs,
)
from artisan.execution.environments.source_membership import source_membership
from artisan.execution.exceptions import AssignmentExecutionError
from artisan.execution.local_software import LocalSoftware
from artisan.execution.scientific_failure import assignment_science
from artisan.schemas.execution.command_witness import PreparedCommandWitness
from artisan.schemas.execution.gpu import (
    GPUDriverIdentity,
    GPUDriverLibrary,
    NativeGPUAllocation,
)
from artisan.schemas.execution.prepared_environment import (
    NATIVE_BINDING_FILENAME,
    NATIVE_DEPENDENCIES_FILENAME,
    PreparedNativeEnvironment,
)
from artisan.schemas.operation_config.environment import Environment
from artisan.schemas.specs.input_models import ExecuteInput
from artisan.utils._command_supervisor import FRAME_LIMIT
from artisan.utils.command_supervisor import (
    CommandSupervisor,
    ManagedCommand,
    managed_invocation,
)
from artisan.utils.external_tools import ExternalToolError, run_command
from artisan.utils.hashing import canonical_json_bytes

pytestmark = pytest.mark.skipif(
    sys.platform != "linux", reason="Native preparation requires Linux"
)

_IGNORED_PARITY_KEYS = frozenset(
    {"HOME", "TMPDIR", "PWD", "OLDPWD", "SHLVL", "_", "INIT_CWD"}
)


def _create_offline_workspace(
    root: Path,
    *,
    activate_body: str = "",
    activation_env: dict[str, str] | None = None,
    multi_platform: bool = False,
) -> Environment:
    root.mkdir(parents=True, exist_ok=True)
    platforms = (
        '["linux-64", "linux-aarch64", "osx-arm64"]'
        if multi_platform
        else '["linux-64"]'
    )
    env_block = ""
    if activation_env:
        lines = "\n".join(f'{k} = "{v}"' for k, v in activation_env.items())
        env_block = f"\n[activation.env]\n{lines}\n"
    script_block = (
        '\n[activation]\nscripts = ["activate.sh"]\n' if activate_body else ""
    )
    (root / "pixi.toml").write_text(
        "[workspace]\n"
        'name = "activation-probe"\n'
        "channels = []\n"
        f"platforms = {platforms}\n"
        'requires-pixi = "==0.83.0"\n'
        f"{script_block}"
        f"{env_block}",
        encoding="utf-8",
    )
    if activate_body:
        script = root / "activate.sh"
        script.write_text(activate_body, encoding="utf-8")
        script.chmod(0o755)
    run_pixi(["lock", "--no-config"], root / "pixi.toml")
    lock_path = root / "pixi.lock"
    lock_doc = yaml.safe_load(lock_path.read_text(encoding="utf-8"))
    for plat in lock_doc["platforms"]:
        lock_doc["environments"]["default"]["packages"].setdefault(plat["name"], [])
    lock_path.write_text(yaml.safe_dump(lock_doc), encoding="utf-8")
    return Environment.from_pixi(root / "pixi.toml")


def _install_pythonless_tool(target: PreparedNativeEnvironment) -> None:
    bin_dir = target.prefix / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    tool = bin_dir / "envdump"
    tool.write_text("#!/bin/sh\nexec /usr/bin/env -0\n", encoding="utf-8")
    tool.chmod(0o755)
    noisy = bin_dir / "noisytool"
    noisy.write_text(
        '#!/bin/sh\necho "out:$PROBE_ACTIVATION part 10"\necho "err:$SELECTED_SECRET" >&2\nexit 3\n',
        encoding="utf-8",
    )
    noisy.chmod(0o755)


def _parse_nul_env(raw: bytes) -> dict[str, str]:
    assert raw.endswith(b"\0")
    parsed: dict[str, str] = {}
    for record in raw[:-1].split(b"\0"):
        key, sep, value = record.decode("utf-8").partition("=")
        assert sep == "="
        parsed[key] = value
    return parsed


def _normalize_for_parity(env: dict[str, str]) -> dict[str, str]:
    cleaned = {k: v for k, v in env.items() if k not in _IGNORED_PARITY_KEYS}
    if "PIXI_ENVIRONMENT_PLATFORMS" in cleaned:
        cleaned["PIXI_ENVIRONMENT_PLATFORMS"] = ",".join(
            sorted(cleaned["PIXI_ENVIRONMENT_PLATFORMS"].split(","))
        )
    return cleaned


def test_live_static_capture_and_full_env_parity_with_pythonless_prefix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    activate_sh = (
        'echo "LIBCIFPP_DATA_DIR has been set to: ${CONDA_PREFIX}/share/libcifpp"\n'
        'export PROBE_ACTIVATION="qualified"\n'
        'export LD_LIBRARY_PATH="${CONDA_PREFIX}/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"\n'
        'export CCD_MIRROR_PATH="${CCD_MIRROR_PATH:-}"\n'
        'export XML_CATALOG_FILES="file://${CONDA_PREFIX}/etc/xml/catalog file:///etc/xml/catalog"\n'
    )
    declaration = _create_offline_workspace(
        tmp_path / "source",
        activate_body=activate_sh,
        activation_env={"PYTHONUNBUFFERED": "1", "MPLBACKEND": "Agg"},
        multi_platform=True,
    )
    cache_root = tmp_path / "cache"
    target = prepare_native_environment(declaration, cache_root=cache_root)
    _install_pythonless_tool(target)
    assert not (target.prefix / "bin/python").exists()

    # Simulate conda etc/conda/activate.d scripts inside the prefix and re-capture.
    activate_d = target.prefix / "etc/conda/activate.d"
    activate_d.mkdir(parents=True, exist_ok=True)
    (activate_d / "dssp_sim_activate.sh").write_text(
        'export LIBCIFPP_DATA_DIR="${CONDA_PREFIX}/share/libcifpp"\n'
        'echo "LIBCIFPP_DATA_DIR has been set to: ${LIBCIFPP_DATA_DIR}"\n',
        encoding="utf-8",
    )
    (activate_d / "libxml2_sim_activate.sh").write_text(
        'export GSETTINGS_SCHEMA_DIR="${CONDA_PREFIX}/share/glib-2.0/schemas"\n',
        encoding="utf-8",
    )
    activation_path = target.workspace / NATIVE_ACTIVATION_FILENAME
    activation_path.unlink()
    backfilled = prepare_native_environment(declaration, cache_root=cache_root)
    assert backfilled == target

    record = load_native_activation(target.dependencies)
    assert record is not None
    assert capture_native_activation(target.dependencies) == record
    assert record is not None
    assert record.activation_mode == "static"
    assert record.workspace == target.workspace
    assert record.prefix == target.prefix
    assert len(activation_path.read_bytes()) < FRAME_LIMIT // 4
    assert record.env["PROBE_ACTIVATION"] == "qualified"
    assert record.env["PYTHONUNBUFFERED"] == "1"
    assert record.env["MPLBACKEND"] == "Agg"
    assert record.env["LIBCIFPP_DATA_DIR"] == str(target.prefix / "share/libcifpp")
    assert record.env["GSETTINGS_SCHEMA_DIR"] == str(
        target.prefix / "share/glib-2.0/schemas"
    )
    assert record.env["LD_LIBRARY_PATH"] == str(target.prefix / "lib")

    # Sidecar must be excluded from EnvironmentSource and source_membership.
    inputs = read_environment_inputs(declaration, platform=target.platform)
    captured = capture_environment_source(inputs)
    assert NATIVE_ACTIVATION_FILENAME not in {f.path for f in captured.source.files}
    before_membership = source_membership(tmp_path / "source", ())
    (tmp_path / "source" / NATIVE_ACTIVATION_FILENAME).write_text("{}")
    assert source_membership(tmp_path / "source", ()) == before_membership
    (tmp_path / "source" / NATIVE_ACTIVATION_FILENAME).unlink()
    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # Compare full env -0 output between direct static execution and pixi run fallback.
    pixi = Path(pixi_executable())
    system_env = Path("/usr/bin/env")
    runtime_env = {"CCD_MIRROR_PATH": "/data/ccd-mirror", "CUSTOM_OPT": "literal $val"}
    monkeypatch.setenv("PYTHONPATH", "/host/leak")
    monkeypatch.setenv("LD_LIBRARY_PATH", "/host/lib-leak")
    monkeypatch.setenv("PIXI_PROJECT_ROOT", "/host/pixi-leak")
    monkeypatch.setenv("AMBIENT_SECRET", "host-secret-leak")
    monkeypatch.delenv("CUDA_VISIBLE_DEVICES", raising=False)

    direct = PreparedCommandEnvironment(
        target,
        pixi,
        system_env,
        tmp_path / "scratch-direct",
        runtime_env,
    )
    direct_argv = direct.wrap_command(["envdump"])
    assert direct_argv == [str(target.prefix / "bin/envdump")]
    direct_proc = subprocess.run(
        direct_argv,
        env=direct.prepare_env(),
        cwd=str(tmp_path),
        capture_output=True,
        check=True,
    )
    direct_env = _parse_nul_env(direct_proc.stdout)

    # Run the identical environment via pixi run fallback (copy without activation sidecar).
    fallback_ws = tmp_path / "fallback-ws"
    fallback_ws.mkdir()
    for name in ("pixi.toml", "pixi.lock", "activate.sh"):
        (fallback_ws / name).write_bytes((target.workspace / name).read_bytes())
    (fallback_ws / "activate.sh").chmod(0o755)
    fallback_target = PreparedNativeEnvironment(
        source=target.source,
        platform=target.platform,
        workspace=fallback_ws,
        prefix=fallback_ws / ".pixi/envs/default",
    )
    fallback_target.prefix.mkdir(parents=True)
    (fallback_target.prefix / "bin").mkdir(parents=True)
    (fallback_target.prefix / "bin/envdump").write_bytes(
        (target.prefix / "bin/envdump").read_bytes()
    )
    (fallback_target.prefix / "bin/envdump").chmod(0o755)
    (fallback_target.prefix / "etc/conda/activate.d").mkdir(parents=True)
    for fname in ("dssp_sim_activate.sh", "libxml2_sim_activate.sh"):
        (fallback_target.prefix / "etc/conda/activate.d" / fname).write_bytes(
            (activate_d / fname).read_bytes()
        )
    fallback_target_json = fallback_target.model_dump_json(indent=2)
    (fallback_ws / NATIVE_BINDING_FILENAME).write_text(fallback_target_json)

    fallback = PreparedCommandEnvironment(
        fallback_target,
        pixi,
        system_env,
        tmp_path / "scratch-fallback",
        runtime_env,
    )
    fallback_argv = fallback.wrap_command(["envdump"])
    assert {"--no-config", "--offline", "--as-is", "--executable"} <= set(fallback_argv)
    fallback_proc = subprocess.run(
        fallback_argv,
        env=fallback.prepare_env(),
        cwd=str(tmp_path),
        capture_output=True,
        check=True,
    )
    fallback_env = _parse_nul_env(fallback_proc.stdout)

    # Relativize workspace prefix paths between target and fallback_target before comparing.
    norm_direct = {
        k: v.replace(str(target.workspace), "<WS>")
        for k, v in _normalize_for_parity(direct_env).items()
    }
    norm_fallback = {
        k: v.replace(str(fallback_target.workspace), "<WS>")
        for k, v in _normalize_for_parity(fallback_env).items()
    }
    assert norm_direct == norm_fallback
    assert direct_env["CCD_MIRROR_PATH"] == "/data/ccd-mirror"
    assert direct_env["CUSTOM_OPT"] == "literal $val"
    assert "PYTHONPATH" not in direct_env
    assert "AMBIENT_SECRET" not in direct_env
    assert direct_env["PIXI_PROJECT_ROOT"] == str(target.workspace)


@pytest.mark.parametrize(
    ("kind", "script"),
    [
        ("home", 'export DYN_VAL="$HOME/cache"\n'),
        ("tmpdir", 'export DYN_VAL="$TMPDIR/work"\n'),
        ("pwd", 'export DYN_VAL="$PWD/rel"\n'),
        ("pid", 'export DYN_VAL="pid-$$"\n'),
    ],
)
def test_dual_probe_routes_dynamic_activation_to_pixi_run_fallback(
    tmp_path: Path, kind: str, script: str
) -> None:
    declaration = _create_offline_workspace(
        tmp_path / f"src-{kind}", activate_body=script
    )
    cache_root = tmp_path / f"cache-{kind}"
    target = prepare_native_environment(declaration, cache_root=cache_root)
    _install_pythonless_tool(target)

    record = load_native_activation(target.dependencies)
    assert record is not None
    assert capture_native_activation(target.dependencies) == record
    assert record is not None
    assert record.activation_mode == "dynamic_pixi_run"
    assert record.env == {}
    assert load_static_activation_env(target.dependencies) is None

    scratch = tmp_path / f"scratch-{kind}"
    env_adapter = PreparedCommandEnvironment(
        target,
        Path(pixi_executable()),
        Path("/usr/bin/env"),
        scratch,
    )
    argv = env_adapter.wrap_command(["envdump"])
    assert argv[1:6] == ["run", "--no-config", "--offline", "--as-is", "--executable"]
    proc = subprocess.run(
        argv,
        env=env_adapter.prepare_env(),
        cwd=str(tmp_path),
        capture_output=True,
        check=True,
    )
    observed = _parse_nul_env(proc.stdout)
    if kind == "home":
        assert observed["DYN_VAL"] == str(scratch / "home/cache")
    elif kind == "tmpdir":
        assert observed["DYN_VAL"] == str(scratch / "tmp/work")
    elif kind == "pwd":
        assert observed["DYN_VAL"] == str(tmp_path / "rel")
    else:
        assert observed["DYN_VAL"].startswith("pid-")


def test_oversized_static_env_falls_back_to_dynamic_pixi_run(tmp_path: Path) -> None:
    big_value = "x" * (_MAX_STATIC_ENV_BYTES + 100)
    declaration = _create_offline_workspace(
        tmp_path / "src",
        activate_body=f'export BIG_STATIC_VAR="{big_value}"\n',
    )
    target = prepare_native_environment(declaration, cache_root=tmp_path / "cache")
    record = load_native_activation(target.dependencies)
    assert record is not None
    assert capture_native_activation(target.dependencies) == record
    assert record is not None
    assert record.activation_mode == "dynamic_pixi_run"
    assert record.env == {}


def test_backfill_outside_rmtree_preserves_valid_workspace_on_capture_error(
    tmp_path: Path,
) -> None:
    declaration = _create_offline_workspace(
        tmp_path / "src",
        activate_body='export STATIC_VAR="ok"\n',
    )
    cache_root = tmp_path / "cache"
    target = prepare_native_environment(declaration, cache_root=cache_root)
    activation_path = target.workspace / NATIVE_ACTIVATION_FILENAME
    activation_path.unlink()

    with (
        patch(
            "artisan.execution.environments.native.install_locked",
            side_effect=AssertionError("Backfill must not reinstall"),
        ),
        patch(
            "artisan.execution.environments.native.capture_native_activation",
            side_effect=RuntimeError("simulated backfill probe error"),
        ),
        pytest.raises(RuntimeError, match="simulated backfill probe error"),
    ):
        prepare_native_environment(declaration, cache_root=cache_root)

    # Existing valid workspace and binding must stay intact!
    assert target.workspace.is_dir()
    assert (target.workspace / NATIVE_DEPENDENCIES_FILENAME).is_file()
    verify_native_environment(target)
    assert not activation_path.exists()

    # Subsequent prepare succeeds and backfills cleanly without reinstalling.
    with patch(
        "artisan.execution.environments.native.install_locked",
        side_effect=AssertionError("Backfill must not reinstall"),
    ):
        restored = prepare_native_environment(declaration, cache_root=cache_root)
    assert restored == target
    assert activation_path.is_file()


def test_activation_rejects_symlinks_tampering_and_same_tick_rewrites(
    tmp_path: Path,
) -> None:
    declaration = _create_offline_workspace(
        tmp_path / "src",
        activate_body='export PROBE_OK="yes"\n',
    )
    cache_root = tmp_path / "cache"
    target = prepare_native_environment(declaration, cache_root=cache_root)
    _install_pythonless_tool(target)
    activation_path = target.workspace / NATIVE_ACTIVATION_FILENAME
    original_bytes = activation_path.read_bytes()
    pixi = Path(pixi_executable())
    system_env = Path("/usr/bin/env")

    # 1. Symlinked .artisan-activation.json must fail closed in load and prepare.
    decoy = tmp_path / "decoy.json"
    decoy.write_bytes(original_bytes)
    activation_path.unlink()
    activation_path.symlink_to(decoy)
    with pytest.raises(ValueError, match="regular non-symlink|symbolic link"):
        PreparedCommandEnvironment(target, pixi, system_env, tmp_path / "s1")
    with pytest.raises(ValueError, match="regular non-symlink|symbolic link"):
        prepare_native_environment(declaration, cache_root=cache_root)
    activation_path.unlink()

    # 2. Tamper vectors all fail closed with ValueError.
    base = json.loads(original_bytes)
    tampered_cases = [
        {**base, "extra_field": "unexpected"},
        {**base, "env_sha256": "0" * 64},
        {**base, "workspace": str(tmp_path / "other-ws")},
        {**base, "prefix": str(target.workspace / ".pixi/envs/other")},
        {**base, "activation_mode": "dynamic_pixi_run"},  # non-empty env
        {
            **base,
            "env": {**base["env"], "HOME": "/hijacked"},
            "env_sha256": hashlib.sha256(
                canonical_json_bytes({**base["env"], "HOME": "/hijacked"})
            ).hexdigest(),
        },
        {
            **base,
            "env": {**base["env"], "CUDA_VISIBLE_DEVICES": "all"},
            "env_sha256": hashlib.sha256(
                canonical_json_bytes({**base["env"], "CUDA_VISIBLE_DEVICES": "all"})
            ).hexdigest(),
        },
        {
            **base,
            "env": {**base["env"], "CONDA_PREFIX": "/wrong/prefix"},
            "env_sha256": hashlib.sha256(
                canonical_json_bytes({**base["env"], "CONDA_PREFIX": "/wrong/prefix"})
            ).hexdigest(),
        },
        {
            **base,
            "env": {**base["env"], "PATH": "/usr/bin:/bin"},
            "env_sha256": hashlib.sha256(
                canonical_json_bytes({**base["env"], "PATH": "/usr/bin:/bin"})
            ).hexdigest(),
        },
        {
            **base,
            "env": {**base["env"], "BAD-NAME": "value"},
            "env_sha256": hashlib.sha256(
                canonical_json_bytes({**base["env"], "BAD-NAME": "value"})
            ).hexdigest(),
        },
        {
            **base,
            "env": {**base["env"], "GOOD_KEY": "bad\0val"},
            "env_sha256": hashlib.sha256(
                canonical_json_bytes({**base["env"], "GOOD_KEY": "bad\0val"})
            ).hexdigest(),
        },
    ]
    for mutated in tampered_cases:
        activation_path.write_text(json.dumps(mutated), encoding="utf-8")
        with pytest.raises(ValueError):
            PreparedCommandEnvironment(target, pixi, system_env, tmp_path / "s2")

    # 3. Same-tick, same-size tamper after initial load must be caught by racy-stat guard.
    fresh_env = {**base["env"], "SAME_LEN": "AAAA"}
    valid_same_len = NativeActivation(
        activation_mode="static",
        env=fresh_env,
        env_sha256=hashlib.sha256(canonical_json_bytes(fresh_env)).hexdigest(),
        workspace=target.workspace,
        prefix=target.prefix,
        pixi_version=target.pixi_version,
    )
    write_native_activation(target.dependencies, valid_same_len)
    loaded = load_static_activation_env(target.dependencies)
    assert loaded is not None
    assert loaded["SAME_LEN"] == "AAAA"
    # Overwrite with exact same byte length (corrupting a digit in env_sha256) in same tick.
    raw_valid = activation_path.read_text(encoding="utf-8")
    flipped = raw_valid.replace(
        valid_same_len.env_sha256,
        ("1" if valid_same_len.env_sha256[0] != "1" else "2")
        + valid_same_len.env_sha256[1:],
    )
    assert len(flipped) == len(raw_valid)
    activation_path.write_text(flipped, encoding="utf-8")
    with pytest.raises(ValueError, match="digest mismatch"):
        load_static_activation_env(target.dependencies)

    # 4. Aged valid file (>60ms) populates _ACTIVATION_CACHE and hits cleanly.
    activation_path.write_bytes(original_bytes)
    aged = time.time() - 1.0
    os.utime(activation_path, (aged, aged))
    # Ensure cached lookup works without error.
    first_env = load_static_activation_env(target.dependencies)
    second_env = load_static_activation_env(target.dependencies)
    assert first_env == second_env


def test_static_activation_keeps_redaction_witness_gpu_and_subtree_reaping(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    declaration = _create_offline_workspace(
        tmp_path / "src",
        activate_body=(
            'export PROBE_ACTIVATION="public-activation-token"\n'
            'export LD_LIBRARY_PATH="${CONDA_PREFIX}/lib"\n'
        ),
    )
    target = prepare_native_environment(declaration, cache_root=tmp_path / "cache")
    _install_pythonless_tool(target)
    pixi = Path(pixi_executable())
    system_env = Path("/usr/bin/env")

    # 1. freeze_runtime_injections still rejects protected software/ownership keys.
    for key in ("PATH", "CONDA_PREFIX", "LD_LIBRARY_PATH", "PIXI_PROJECT_ROOT", "HOME"):
        with pytest.raises(ValueError, match="controls"):
            PreparedCommandEnvironment(target, pixi, system_env, tmp_path, {key: "/x"})

    # 2. external_tools sensitive_environment must NOT redact activation vars, ONLY self.env!
    env_adapter = PreparedCommandEnvironment(
        target,
        pixi,
        system_env,
        tmp_path / "redact-scratch",
        {"SELECTED_SECRET": "super-secret-token"},
    )
    assert "PROBE_ACTIVATION" not in env_adapter.env
    assert "PATH" not in env_adapter.env
    with managed_invocation(), pytest.raises(ExternalToolError) as err_info:
        run_command(env_adapter, ["noisytool"])
    text = str(err_info.value)
    assert "out:public-activation-token" in text
    assert "super-secret-token" not in text
    assert "<redacted>" in text

    # 3. WitnessInvocation + PreparedExecuteRouter with static activation.
    witness_bin = tmp_path / "stub-witness"
    witness_bin.write_text(
        f"#!{sys.executable}\n"
        "import json, subprocess, sys\n"
        "from pathlib import Path\n"
        "receipt, nonce, *cmd = sys.argv[1:]\n"
        "res = subprocess.run(cmd)\n"
        'Path(receipt).write_text(json.dumps({"nonce": nonce, "kind": "exit", "code": res.returncode}))\n'
        "sys.exit(res.returncode)\n",
        encoding="utf-8",
    )
    witness_bin.chmod(0o755)
    witness = PreparedCommandWitness(
        executable=witness_bin,
        architecture="x86_64",
        source_sha256="a" * 64,
        binary_sha256="b" * 64,
        recipe_sha256="c" * 64,
        builder_digest="d" * 64,
        compiler_version="stub",
        compiler_files=(),
    )
    router = PreparedExecuteRouter(
        target,
        pixi=pixi,
        system_env=system_env,
        runtime_env={"SELECTED_SECRET": "super-secret-token", "SLURM_PROCID": "0"},
        public_runtime_env=("SLURM_PROCID",),
        witness=witness,
    )
    op = SimpleNamespace(
        is_command_op=lambda: True,
        run_function_as_command=True,
        execute_command=lambda _inputs: ["noisytool"],
    )
    with (
        managed_invocation(),
        assignment_science(),
        pytest.raises(AssignmentExecutionError) as exec_err,
    ):
        router.route_execute(
            op, [ExecuteInput(str(tmp_path))], str(tmp_path / "router-sb")
        )
    assert exec_err.value.phase == "execute"
    assert "exit code 3" in str(exec_err.value)
    assert "out:public-activation-token part 10" in str(exec_err.value)
    assert "super-secret-token" not in str(exec_err.value)

    # 4. native_gpu_command preserves activation LD_LIBRARY_PATH after <scratch>/gpu-driver.
    driver_dir = tmp_path / "host-gpu"
    driver_dir.mkdir()
    libs = []
    for lib_name in ("libcuda.so.1", "libnvidia-ptxjitcompiler.so.1"):
        lib = driver_dir / lib_name
        lib.write_text(lib_name, encoding="utf-8")
        libs.append(
            GPUDriverLibrary(
                name=lib_name,
                path=lib,
                sha256=hashlib.sha256(lib.read_bytes()).hexdigest(),
            )
        )
    allocation = NativeGPUAllocation(
        devices=("GPU-00000000-0000-0000-0000-000000000001",),
        driver=GPUDriverIdentity(
            driver_version="synthetic",
            device_models=("synthetic",),
            libcuda_sha256=libs[0].sha256,
            nvidia_smi_sha256="e" * 64,
        ),
        libraries=tuple(libs),
        shell_sha256="f" * 64,
    )
    gpu_scratch = tmp_path / "gpu-scratch"
    gpu_adapter = PreparedCommandEnvironment(
        target, pixi, system_env, gpu_scratch, gpu=allocation
    )
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "all")
    gpu_proc = subprocess.run(
        gpu_adapter.wrap_command(["envdump"]),
        env=gpu_adapter.prepare_env(),
        capture_output=True,
        check=True,
    )
    gpu_env = _parse_nul_env(gpu_proc.stdout)
    assert gpu_env["CUDA_VISIBLE_DEVICES"] == allocation.devices[0]
    assert gpu_env["LD_LIBRARY_PATH"] == (
        f"{gpu_scratch / 'gpu-driver'}:{target.prefix / 'lib'}"
    )

    # 5. CommandTree subtree reaping on cancellation under static activation.
    marker = tmp_path / "pids.json"
    spawner = target.prefix / "bin/spawn-tree"
    spawner.write_text(
        f"#!{sys.executable}\n"
        "import json, os, subprocess, sys, time\n"
        "from pathlib import Path\n"
        "child = subprocess.Popen(['/bin/sh', '-c', 'sleep 60'], "
        "stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
        f"Path({str(marker)!r}).write_text(json.dumps([os.getpid(), child.pid]))\n"
        "time.sleep(60)\n",
        encoding="utf-8",
    )
    spawner.chmod(0o755)
    tree_adapter = PreparedCommandEnvironment(
        target, pixi, system_env, tmp_path / "tree-scratch"
    )
    owner = CommandSupervisor.start()
    cmd: ManagedCommand | None = None
    try:
        cmd = ManagedCommand(
            owner.attachment,
            tree_adapter.wrap_command(["spawn-tree"]),
            tree_adapter.prepare_env(),
            str(tmp_path),
            merged=False,
            external=False,
        )
        deadline = time.monotonic() + 10
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert marker.exists()
        pids = json.loads(marker.read_text(encoding="utf-8"))
        cmd.interrupt(RuntimeError("requested cancellation"))
        assert cmd.state == "closed"
        cmd.communicate()
        assert owner.finish(time.monotonic() + 3).state == "closed"
    finally:
        owner.request_close(time.monotonic() + 3)
        if cmd is not None:
            cmd.dispose()
        owner.finish(time.monotonic() + 3)
    for pid in pids:
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)


def test_local_software_with_static_activation_preserves_handoff(
    tmp_path: Path,
) -> None:
    declaration = _create_offline_workspace(
        tmp_path / "src",
        activate_body='export PROBE_VAL="static-ok"\n',
    )
    target = prepare_native_environment(declaration, cache_root=tmp_path / "cache")
    _install_pythonless_tool(target)
    software = LocalSoftware(
        tmp_path / "cache",
        Path(pixi_executable()),
        Path("/usr/bin/env"),
        {"TOKEN_VAL": "runtime-token"},
    )
    adapter = PreparedCommandEnvironment(
        target,
        Path(pixi_executable()),
        Path("/usr/bin/env"),
        tmp_path / "scratch",
        software.runtime_env,
        local_software=software,
    )
    prepared_env = adapter.prepare_env()
    assert prepared_env["PROBE_VAL"] == "static-ok"
    assert prepared_env["TOKEN_VAL"] == "runtime-token"
    assert "_ARTISAN_LOCAL_SOFTWARE" in prepared_env
    assert adapter.wrap_command(["envdump"]) == [str(target.prefix / "bin/envdump")]


def test_capture_rejects_gpu_keys_in_activation(tmp_path: Path) -> None:
    declaration = _create_offline_workspace(
        tmp_path / "src",
        activate_body='export CUDA_VISIBLE_DEVICES="0"\n',
    )
    cache_root = tmp_path / "cache"
    with pytest.raises(ValueError, match="GPU visibility"):
        prepare_native_environment(declaration, cache_root=cache_root)


@pytest.mark.parametrize(
    "value",
    ["$PIXI_PROJECT_ROOT/src/app/table.json", "/data:$PIXI_PROJECT_ROOT/src:/more"],
)
def test_activation_of_local_package_source_is_rejected(
    tmp_path: Path, value: str
) -> None:
    declaration = _create_offline_workspace(
        tmp_path / "src", activation_env={"TABLE": value}
    )
    target = prepare_native_environment(declaration, cache_root=tmp_path / "cache")

    reject_activation_of_omitted_files(target.dependencies, {"other/table.json"})
    with pytest.raises(ValueError, match=r"TABLE refers to src.* assets"):
        reject_activation_of_omitted_files(target.dependencies, {"src/app/table.json"})


@pytest.mark.parametrize(
    ("readme_rel", "activation_value"),
    [
        ("README.md", "$PIXI_PROJECT_ROOT/README.md"),
        ("docs/README.md", "$PIXI_PROJECT_ROOT/docs/README.md"),
        ("docs/README.md", "$PIXI_PROJECT_ROOT/docs"),
    ],
)
def test_activation_pointing_at_omitted_readme_fails_fast_unless_in_assets(
    tmp_path: Path, readme_rel: str, activation_value: str
) -> None:
    from dataclasses import replace

    from artisan.execution.environments import _wheel_builder, native
    from artisan.execution.environments.local_packages import LocalPackageSelection
    from artisan.execution.environments.source import (
        EnvironmentInputs,
        LocalPackageInput,
    )
    from artisan.schemas.execution.prepared_environment import (
        DerivedWheel,
        LocalPackageSource,
        SourcePayload,
    )

    def _build_project(root: Path, *, include_asset: bool) -> Environment:
        (root / "src/demo").mkdir(parents=True)
        (root / ".gitignore").write_text("__pycache__/\n")
        (root / "src/demo/__init__.py").write_text("X = 1\n")
        readme_file = root / readme_rel
        readme_file.parent.mkdir(parents=True, exist_ok=True)
        readme_file.write_text("# Readme content\n")
        (root / "pyproject.toml").write_text(
            '[build-system]\nrequires=["hatchling==1.31.0"]\nbuild-backend="hatchling.build"\n'
            f'[project]\nname="demo"\nversion="0.1.0"\nreadme="{readme_rel}"\n'
            'requires-python=">=3.12"\n'
            '[tool.hatch.build.targets.wheel]\npackages=["src/demo"]\n',
            encoding="utf-8",
        )
        asset_block = (
            f'\n[tool.dexterity-artisan.environment]\nassets = ["{readme_rel}"]\n'
            if include_asset
            else ""
        )
        manifest = root / "pixi.toml"
        manifest.write_text(
            '[workspace]\nname="demo"\nchannels=[]\n'
            'platforms=["linux-64"]\nrequires-pixi="==0.83.0"\n'
            f'[activation.env]\nREADME_REF = "{activation_value}"\n'
            f"{asset_block}",
            encoding="utf-8",
        )
        run_pixi(["lock", "--no-config"], manifest)
        lock_path = root / "pixi.lock"
        lock_doc = yaml.safe_load(lock_path.read_text(encoding="utf-8"))
        for plat in lock_doc["platforms"]:
            lock_doc["environments"]["default"]["packages"].setdefault(plat["name"], [])
        lock_path.write_text(yaml.safe_dump(lock_doc), encoding="utf-8")
        return Environment.from_pixi(manifest)

    def _fake_capture(inputs: object, **_kwargs: object) -> _wheel_builder._BuildSource:
        assert isinstance(inputs, EnvironmentInputs)
        root = Path(inputs.declaration.manifest).parent
        locked = LocalPackageInput(
            root=".",
            name="demo",
            version="0.1.0",
            requirements=(),
            requires_python=">=3.12",
        )
        pkg = LocalPackageSource(
            root=".",
            name="demo",
            version="0.1.0",
            files=(".gitignore", "pyproject.toml", "src/demo/__init__.py"),
            payloads=(
                SourcePayload(path="demo/__init__.py", source="src/demo/__init__.py"),
            ),
            scan_roots=("src/demo",),
            membership_sha256=source_membership(root, ("src/demo",)),
            readme_placeholder=readme_rel,
        )
        selection = LocalPackageSelection(locked=locked, source=pkg)
        captured = capture_environment_source(
            replace(inputs, packages=(locked,)), (pkg,)
        )
        return _wheel_builder._BuildSource(captured, (selection,), None)

    omitted_decl = _build_project(tmp_path / "omitted", include_asset=False)
    with (
        patch.object(_wheel_builder, "capture_build_source", side_effect=_fake_capture),
        patch.object(native, "_install_local_packages", return_value=()),
        pytest.raises(ValueError, match=r"README_REF refers to .* assets"),
    ):
        prepare_native_environment(omitted_decl, cache_root=tmp_path / "cache-omitted")

    synthetic_wheel = DerivedWheel(
        name="demo",
        version="0.1.0",
        source_root=".",
        source_digest="a" * 64,
        builder_digest="b" * 64,
        filename="demo-0.1.0-py3-none-any.whl",
        sha256="c" * 64,
    )
    asset_decl = _build_project(tmp_path / "asset", include_asset=True)
    with (
        patch.object(_wheel_builder, "capture_build_source", side_effect=_fake_capture),
        patch.object(
            native, "_install_local_packages", return_value=(synthetic_wheel,)
        ),
        patch.object(native, "verify_current_source"),
        patch.object(native, "publish_native_environment"),
        patch.object(native, "_verify_binding", return_value=SimpleNamespace()),
    ):
        prepare_native_environment(asset_decl, cache_root=tmp_path / "cache-asset")


@pytest.mark.parametrize("script", ["", 'export DYN_VAL="pid-$$"\n'])
@pytest.mark.parametrize("callbacks", [False, True])
def test_local_programs_come_just_before_dependency_programs_in_every_launch(
    tmp_path: Path, script: str, callbacks: bool
) -> None:
    declaration = _create_offline_workspace(
        tmp_path / "src", activate_body=f'{script}export PATH="/project/tools:$PATH"\n'
    )
    target = prepare_native_environment(declaration, cache_root=tmp_path / "cache")
    _install_pythonless_tool(target)
    assert target.code is not None
    (target.code / "bin").mkdir()
    environment: PreparedCommandEnvironment | CallbackCommandEnvironment
    environment = PreparedCommandEnvironment(
        target.model_copy(update={"wheels": (SimpleNamespace(),)}),
        Path(pixi_executable()),
        Path("/usr/bin/env"),
        tmp_path / "scratch",
        env={"SELECTED": "a b"},
    )
    if callbacks:
        environment = CallbackCommandEnvironment(
            environment, {CALLBACK_SOCKET_ENV: "/tmp/callback"}
        )

    completed = subprocess.run(
        environment.wrap_command(["envdump"]),
        env=environment.prepare_env(),
        capture_output=True,
        check=True,
    )

    observed = _parse_nul_env(completed.stdout)
    assert observed["PATH"].split(os.pathsep)[:3] == [
        "/project/tools",
        str(target.code / "bin"),
        str(target.prefix / "bin"),
    ]
    assert observed["SELECTED"] == "a b"
    assert observed.get(CALLBACK_SOCKET_ENV) == ("/tmp/callback" if callbacks else None)
