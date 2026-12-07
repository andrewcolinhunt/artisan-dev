"""Bound observed editable payloads to actual installed literal import roots."""

from __future__ import annotations

import importlib.metadata
import json
import os
from pathlib import Path, PurePosixPath
from types import SimpleNamespace

import pytest

from artisan.execution.environments._distribution_index import (
    distribution_top_levels,
    installed_packages_distributions,
)
from artisan.execution.environments.observed_sources import observed_editable_sources
from artisan.execution.runtime_compatibility import capture_runtime_compatibility
from artisan.execution.worker_bootstrap import (
    execute_worker_call,
    serialize_worker_call,
)
from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES


@pytest.fixture
def installed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
    project, site = tmp_path / "project", tmp_path / "site"
    package = project / "src/application"
    package.mkdir(parents=True)
    site.mkdir()
    (package / "__init__.py").write_text("VALUE = 1\n")
    (project / ".env").write_text("PRIVATE_SENTINEL=outside_import_payload\n")
    pointer = site / "editable.pth"
    pointer.write_text(str(project / "src") + "\n")
    distribution = SimpleNamespace(
        version="1.0",
        files=(PurePosixPath("editable.pth"),),
        locate_file=lambda path: site / path,
        read_text=lambda name: json.dumps(
            {"url": project.as_uri(), "dir_info": {"editable": True}}
        )
        if name == "direct_url.json"
        else None,
    )
    monkeypatch.setattr(importlib.metadata, "distribution", lambda name: distribution)
    monkeypatch.setattr(
        importlib.metadata,
        "packages_distributions",
        lambda: {"application": ["demo-app"]},
    )
    return package, pointer


def test_observation_reads_only_import_payload_and_detects_additions(
    installed: tuple[Path, Path],
) -> None:
    package, _ = installed
    initial = observed_editable_sources(("demo-app",))
    assert initial == {"demo-app": {"application/__init__.py": package / "__init__.py"}}
    cache = package / "__pycache__"
    cache.mkdir()
    (cache / "generated.pyc").write_bytes(b"interpreter-cache")
    assert observed_editable_sources(("demo-app",)) == initial
    (package / "new.py").write_text("VALUE = 2\n")
    assert "application/new.py" in observed_editable_sources(("demo-app",))["demo-app"]


def test_literal_editable_discovers_imports_without_top_level_metadata(
    installed: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    package, _ = installed
    monkeypatch.setattr(importlib.metadata, "packages_distributions", dict)
    assert observed_editable_sources(("demo-app",)) == {
        "demo-app": {"application/__init__.py": package / "__init__.py"}
    }


@pytest.mark.parametrize("hook", ["import arbitrary_hook", "relative/path", "/tmp"])
def test_observation_rejects_executable_or_unowned_mappings(
    installed: tuple[Path, Path], hook: str
) -> None:
    _, pointer = installed
    pointer.write_text(hook + "\n")
    with pytest.raises(ValueError, match="hooks"):
        observed_editable_sources(("demo-app",))


def test_observation_rejects_symlink_payload(installed: tuple[Path, Path]) -> None:
    package, _ = installed
    (package / "indirect.py").symlink_to(package / "__init__.py")
    with pytest.raises(ValueError, match="symbolic"):
        observed_editable_sources(("demo-app",))


@pytest.mark.parametrize("change", ["bytes", "added-source", "executable-hook"])
def test_worker_compatibility_does_not_inspect_editable_payloads(
    installed: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    package, pointer = installed
    names = (*TRANSPORT_PACKAGES, "demo-app")
    monkeypatch.setattr(
        importlib.metadata,
        "packages_distributions",
        lambda: {"application": list(names)},
    )
    compatibility = capture_runtime_compatibility(names)
    call = serialize_worker_call(lambda: None, compatibility=compatibility)
    if change == "bytes":
        (package / "__init__.py").write_text("CHANGED = True\n")
    elif change == "added-source":
        (package / "extra.py").write_text("ADDED = True\n")
    else:
        pointer.write_text("import unqualified_hook\n")
    monkeypatch.setattr(
        Path, "read_bytes", lambda *_: pytest.fail("Compatibility read payload bytes")
    )
    monkeypatch.setattr(
        Path, "rglob", lambda *_: pytest.fail("Compatibility traversed package files")
    )
    monkeypatch.setattr(
        os, "scandir", lambda *_: pytest.fail("Compatibility scanned package files")
    )
    assert execute_worker_call(call) is None


def test_worker_package_version_change_rejects_before_deserialization(
    installed: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    names = (*TRANSPORT_PACKAGES, "demo-app")
    compatibility = capture_runtime_compatibility(names)
    call = serialize_worker_call(lambda: None, compatibility=compatibility)
    distribution = importlib.metadata.distribution("demo-app")
    monkeypatch.setattr(distribution, "version", "2.0")
    monkeypatch.setattr(
        "cloudpickle.loads",
        lambda *_: pytest.fail("Incompatible package reached deserialization"),
    )
    with pytest.raises(ValueError, match="prepared metadata"):
        execute_worker_call(call)


def test_installed_packages_distributions_matches_stdlib() -> None:
    expected = {
        module: sorted(names)
        for module, names in importlib.metadata.packages_distributions().items()
        if module != "__pycache__"
    }
    observed = {
        module: sorted(names)
        for module, names in installed_packages_distributions().items()
    }
    assert "__pycache__" not in observed
    assert observed == expected


def test_distribution_top_levels_handles_record_edge_cases_and_missing_name(
    tmp_path: Path,
) -> None:
    dist_dir = tmp_path / "sample-1.0.dist-info"
    dist_dir.mkdir()
    (dist_dir / "METADATA").write_text("Version: 1.0\n")
    (dist_dir / "RECORD").write_text(
        '"comma,pkg/__init__.py",,\n'
        "native_ext.cpython-312-x86_64-linux-gnu.so,,\n"
        "sample.libs/libfoo.so,,\n"
        "__pycache__/missing.cpython-312.pyc,,\n"
        "pkg/mod.py,,\n"
        "single.py,,\n"
    )
    dist = importlib.metadata.PathDistribution(dist_dir)
    assert dist.metadata.get("Name") is None
    assert distribution_top_levels(dist) == (
        "comma,pkg",
        "native_ext",
        "pkg",
        "single",
    )

    legacy_mod = tmp_path / "legacy_mod"
    legacy_mod.mkdir()
    (legacy_mod / "__init__.py").write_text("VALUE = 1\n")
    egg_dir = tmp_path / "legacy-1.0.egg-info"
    egg_dir.mkdir()
    (egg_dir / "PKG-INFO").write_text("Name: legacy\nVersion: 1.0\n")
    (egg_dir / "installed-files.txt").write_text("../legacy_mod/__init__.py\n")
    assert distribution_top_levels(importlib.metadata.PathDistribution(egg_dir)) == (
        "legacy_mod",
    )


def test_observation_rejects_symlink_dirs_non_regular_files_and_skips_nested_pycache(
    installed: tuple[Path, Path], tmp_path: Path
) -> None:
    package, _ = installed
    nested = package / "sub"
    nested.mkdir()
    (nested / "mod.py").write_text("X = 1\n")
    nested_cache = nested / "__pycache__"
    nested_cache.mkdir()
    (nested_cache / "mod.cpython-312.pyc").write_bytes(b"cache")
    result = observed_editable_sources(("demo-app",))
    assert set(result["demo-app"]) == {
        "application/__init__.py",
        "application/sub/mod.py",
    }

    outside = tmp_path / "outside"
    outside.mkdir()
    (nested / "linked_dir").symlink_to(outside)
    with pytest.raises(ValueError, match="symbolic"):
        observed_editable_sources(("demo-app",))
    (nested / "linked_dir").unlink()

    fifo = nested / "pipe"
    os.mkfifo(fifo)
    try:
        with pytest.raises(ValueError, match="regular files"):
            observed_editable_sources(("demo-app",))
    finally:
        fifo.unlink()

    top_link = package.parent / "linked_pkg"
    top_link.symlink_to(outside)
    with pytest.raises(ValueError, match="symbolic"):
        observed_editable_sources(("demo-app",), owners={"linked_pkg": ["demo-app"]})


def test_observation_skips_packages_distributions_for_non_editables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        importlib.metadata,
        "packages_distributions",
        lambda: pytest.fail("Non-editable packages triggered packages_distributions"),
    )
    assert observed_editable_sources(("pydantic",)) == {}
