"""Canonical Modal GPU type catalog, validation matrix, and fail-fast contracts."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

from artisan.modal import CANONICAL_MODAL_GPU_TYPES as PUBLIC_CANONICAL_GPU_TYPES
from artisan.modal import ModalRunner, runner
from artisan.modal.gpu_types import (
    _DISALLOWED_MODAL_GPU_FALLBACKS,
    _MODAL_GPU_ALIASES,
    CANONICAL_MODAL_GPU_TYPES,
    validate_modal_gpu_type,
)
from artisan.modal.resolution import function_profile
from artisan.operations.examples.data_transformer import DataTransformer
from artisan.orchestration.runner_api import (
    Environment,
    RunnerResources,
    compile_definition,
)


def test_canonical_gpu_catalog_invariants() -> None:
    assert PUBLIC_CANONICAL_GPU_TYPES is CANONICAL_MODAL_GPU_TYPES
    assert isinstance(CANONICAL_MODAL_GPU_TYPES, frozenset)
    assert CANONICAL_MODAL_GPU_TYPES
    for gpu_type in CANONICAL_MODAL_GPU_TYPES:
        assert isinstance(gpu_type, str)
        assert gpu_type == gpu_type.strip().upper()
        assert gpu_type
        assert ":" not in gpu_type

    alias_keys = frozenset(_MODAL_GPU_ALIASES)
    assert CANONICAL_MODAL_GPU_TYPES.isdisjoint(alias_keys)
    assert CANONICAL_MODAL_GPU_TYPES.isdisjoint(_DISALLOWED_MODAL_GPU_FALLBACKS)
    assert alias_keys.isdisjoint(_DISALLOWED_MODAL_GPU_FALLBACKS)
    for alias_name, alias in _MODAL_GPU_ALIASES.items():
        assert alias_name == alias_name.strip().upper()
        assert alias.canonical
        for target in alias.canonical:
            assert target in CANONICAL_MODAL_GPU_TYPES


@pytest.mark.parametrize("gpu_type", sorted(CANONICAL_MODAL_GPU_TYPES))
@pytest.mark.parametrize("count", [1, 2])
def test_canonical_gpu_types_match_pinned_sdk_wire_format(
    gpu_type: str, count: int
) -> None:
    from modal._resources import convert_fn_config_to_resources_config
    from modal._utils.function_utils import parse_gpu_config

    profile = function_profile(
        "im-qualified", RunnerResources(gpus=count, extra={"gpu_type": gpu_type})
    )
    assert (profile.gpu_count, profile.gpu_type) == (count, gpu_type)
    spec = f"{profile.gpu_type}:{profile.gpu_count}"
    parsed = parse_gpu_config(spec)
    assert (parsed.count, parsed.gpu_type) == (count, gpu_type)
    resources = convert_fn_config_to_resources_config(
        cpu=None, memory=None, gpu=spec, ephemeral_disk=None
    )
    assert (resources.gpu_config.count, resources.gpu_config.gpu_type) == (
        count,
        gpu_type,
    )


def test_pinned_sdk_does_not_canonicalize_aliases_client_side() -> None:
    from modal._utils.function_utils import parse_gpu_config

    a100 = parse_gpu_config("A100:1")
    a10 = parse_gpu_config("A10:1")
    assert (a100.count, a100.gpu_type) == (1, "A100")
    assert (a10.count, a10.gpu_type) == (1, "A10")


@pytest.mark.parametrize("extra", [{}, {"gpu_type": ""}])
def test_cpu_only_accepts_absent_or_empty_gpu_type(extra: dict[str, object]) -> None:
    profile = function_profile("im-qualified", RunnerResources(gpus=0, extra=extra))
    assert (profile.gpu_count, profile.gpu_type) == (0, "")


@pytest.mark.parametrize("gpu_type", ["A10G", "   "])
def test_cpu_only_rejects_non_empty_gpu_type(gpu_type: str) -> None:
    with pytest.raises(ValueError, match="Modal") as caught:
        function_profile(
            "im-qualified", RunnerResources(gpus=0, extra={"gpu_type": gpu_type})
        )
    assert "gpus=0" in str(caught.value)


@pytest.mark.parametrize("gpus", [0, 1])
@pytest.mark.parametrize(
    ("bad_value", "expected_type"),
    [
        (None, "NoneType"),
        (["H100", "A100"], "list"),
        (123, "int"),
    ],
)
def test_non_string_gpu_type_raises_type_specific_value_error(
    gpus: int, bad_value: object, expected_type: str
) -> None:
    with pytest.raises(ValueError, match="Modal") as caught:
        function_profile(
            "im-qualified", RunnerResources(gpus=gpus, extra={"gpu_type": bad_value})
        )
    message = str(caught.value)
    assert "single canonical string" in message
    assert expected_type in message


@pytest.mark.parametrize(
    ("extra", "expected_key"),
    [
        ({"gpu_type": "A10G", "other": True}, "'other'"),
        ({"region": "us-east"}, "'region'"),
    ],
)
def test_unknown_extra_keys_rejected_with_key_names(
    extra: dict[str, object], expected_key: str
) -> None:
    with pytest.raises(
        ValueError, match="Modal accepts only the gpu_type provider resource option"
    ) as caught:
        function_profile("im-qualified", RunnerResources(gpus=1, extra=extra))
    assert expected_key in str(caught.value)


@pytest.mark.parametrize(
    ("raw", "expected_fragments"),
    [
        # Known aliases (including case/whitespace variations)
        ("A100", ("'A100-40GB'", "'A100-80GB'")),
        ("a100", ("'A100-40GB'", "'A100-80GB'")),
        (" A100 ", ("'A100-40GB'", "'A100-80GB'")),
        ("A10", ("'A10G'",)),
        ("a10", ("'A10G'",)),
        # Disallowed fallbacks and auto-upgrade specifiers
        ("ANY", ("without fallback or automatic upgrade", "A100-80GB")),
        ("any", ("without fallback or automatic upgrade", "A100-80GB")),
        ("B200+", ("without fallback or automatic upgrade", "B200")),
        ("b200+", ("without fallback or automatic upgrade", "B200")),
        # Case or whitespace mismatches against canonical values
        ("a100-80gb", ("exact canonical spelling", "'A100-80GB'")),
        (" l4 ", ("exact canonical spelling", "'L4'")),
        ("h100!", ("exact canonical spelling", "'H100!'")),
        ("rtx-pro-6000", ("exact canonical spelling", "'RTX-PRO-6000'")),
        # Count suffixes (canonical, alias, fallback, unknown, empty base)
        ("A10G:2", ("RunnerResources(gpus=...", "'A10G'")),
        ("A100:2", ("RunnerResources(gpus=...", "'A100-40GB'", "'A100-80GB'")),
        ("A10:2", ("RunnerResources(gpus=...", "'A10G'")),
        ("B200+:2", ("RunnerResources(gpus=...", "disallowed fallback", "B200")),
        ("ANY:1", ("RunnerResources(gpus=...", "disallowed fallback", "T4")),
        (":2", ("RunnerResources(gpus=...", "Supported values:")),
        ("V100:1", ("RunnerResources(gpus=...", "Supported values:")),
        # Missing, empty, or whitespace-only
        ("", ("explicit canonical gpu_type", "Supported values:")),
        ("   ", ("explicit canonical gpu_type", "Supported values:")),
        # Unknown or retired SKUs
        ("V100", ("Unknown Modal gpu_type", "'V100'", "Supported values:")),
        ("H1000", ("Unknown Modal gpu_type", "'H1000'", "Supported values:")),
        ("A100-40G", ("Unknown Modal gpu_type", "'A100-40G'", "Supported values:")),
    ],
)
def test_validate_modal_gpu_type_diagnostics(
    raw: str, expected_fragments: tuple[str, ...]
) -> None:
    with pytest.raises(ValueError, match="Modal") as caught:
        validate_modal_gpu_type(raw)
    message = str(caught.value)
    for fragment in expected_fragments:
        assert fragment in message
    with pytest.raises(ValueError, match="Modal") as profile_caught:
        function_profile(
            "im-qualified", RunnerResources(gpus=1, extra={"gpu_type": raw})
        )
    assert str(profile_caught.value) == message


def test_missing_gpu_type_key_with_positive_gpus_lists_supported_values() -> None:
    with pytest.raises(ValueError, match="Modal") as caught:
        function_profile("im-qualified", RunnerResources(gpus=1, extra={}))
    message = str(caught.value)
    assert "Supported values:" in message
    for gpu_type in sorted(CANONICAL_MODAL_GPU_TYPES):
        assert gpu_type in message


def test_import_canonical_gpu_types_and_fail_fast_without_modal_sdk(
    tmp_path: Path,
) -> None:
    program = """
import importlib.abc
import sys
from pathlib import Path

class BlockModalSDK(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.partition(".")[0] == "modal":
            raise AssertionError(f"Unexpected modal import: {fullname}")

sys.meta_path.insert(0, BlockModalSDK())

from artisan.modal import CANONICAL_MODAL_GPU_TYPES, ModalRunner
from artisan.operations.examples.data_transformer import DataTransformer
from artisan.orchestration.runner_api import (
    Environment,
    RunnerResources,
    compile_definition,
)

assert "A100-80GB" in CANONICAL_MODAL_GPU_TYPES
assert "A100" not in CANONICAL_MODAL_GPU_TYPES

provider = ModalRunner(
    Environment.from_pixi(Path(sys.argv[1]), name="worker"),
    "sample",
    cache_root=Path(sys.argv[2]),
)
bad_resources = RunnerResources(gpus=1, extra={"gpu_type": "A100"})
plan = compile_definition(DataTransformer)

for label, action in (
    ("prepare", lambda: provider.prepare(DataTransformer, runner_resources=bad_resources)),
    ("resolve", lambda: provider.resolve(plan, bad_resources)),
):
    try:
        action()
    except ValueError as exc:
        message = str(exc)
        assert "A100-40GB" in message and "A100-80GB" in message, (label, message)
    else:
        raise AssertionError(f"{label} did not reject alias A100")
"""
    result = subprocess.run(
        [sys.executable, "-c", program, str(tmp_path / "pixi.toml"), str(tmp_path)],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_prepare_and_resolve_fail_before_volume_or_image_lookup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for attr in ("resolve_volume_mounts", "lookup_image", "prepare_image"):
        monkeypatch.setattr(
            runner,
            attr,
            Mock(side_effect=AssertionError(f"{attr} called despite invalid gpu_type")),
        )
    monkeypatch.setattr(
        ModalRunner,
        "_providers",
        Mock(side_effect=AssertionError("_providers called despite invalid gpu_type")),
    )
    provider = ModalRunner(
        Environment.from_pixi(tmp_path / "pixi.toml"),
        "sample",
        cache_root=tmp_path,
    )
    bad = RunnerResources(gpus=1, extra={"gpu_type": "A100"})
    with pytest.raises(ValueError, match="A100-40GB"):
        provider.prepare(DataTransformer, runner_resources=bad)
    with pytest.raises(ValueError, match="A100-40GB"):
        provider.resolve(compile_definition(DataTransformer), bad)
