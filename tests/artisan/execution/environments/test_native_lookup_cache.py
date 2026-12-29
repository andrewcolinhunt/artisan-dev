"""Stat-validated lookup caching, cold-path prefiltering, and invalidation."""

from __future__ import annotations

import hashlib
import json
import os
import sys
import threading
from pathlib import Path
from unittest.mock import patch
from zipfile import Path as ZipPath
from zipfile import ZipFile

import pytest
from fixtures.prepared_layout import write_prepared_environment

from artisan.execution.environments import native, source_membership
from artisan.execution.environments.native import (
    _NATIVE_LOOKUP_CACHE,
    lookup_native_environment,
)
from artisan.execution.environments.native_target import NATIVE_ACTIVATION_FILENAME
from artisan.execution.environments.source import (
    capture_environment_source,
    read_environment_inputs,
)
from artisan.execution.environments.source_membership import (
    source_matches,
)
from artisan.execution.environments.source_membership import (
    source_membership as compute_source_membership,
)
from artisan.orchestration.runner_api import wheel_builder_digest
from artisan.schemas.execution.prepared_environment import (
    NATIVE_BINDING_FILENAME,
    DerivedWheel,
    LocalPackageSource,
    PreparedNativeEnvironment,
    SourcePayload,
)
from artisan.schemas.operation_config.environment import Environment

pytestmark = pytest.mark.skipif(
    sys.platform != "linux", reason="Native preparation requires Linux"
)


def _create_package_source(
    root: Path, *, parent_dir: Path | None = None
) -> tuple[Path, Environment, PreparedNativeEnvironment]:
    source_dir = (parent_dir / "pkg") if parent_dir else (root / "source")
    source_dir.mkdir(parents=True)
    (source_dir / "pyproject.toml").write_text(
        '[project]\nname="probe"\nversion="0.1.0"\nrequires-python=">=3.12"\n'
        '[build-system]\nrequires=["hatchling==1.31.0"]\nbuild-backend="hatchling.build"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["src/probe"]\n'
        '[tool.pixi.workspace]\nname="probe"\nplatforms=["linux-64"]\n'
        '[tool.pixi.activation]\nscripts=["activate.sh"]\n',
        encoding="utf-8",
    )
    (source_dir / "activate.sh").write_text("export PROBE=1\n", encoding="utf-8")
    (source_dir / "activate.sh").chmod(0o644)
    sub = source_dir / "src/probe/sub"
    sub.mkdir(parents=True)
    (source_dir / "src/probe/__init__.py").write_text("value = 1\n", encoding="utf-8")
    (sub / "mod.py").write_text("sub = 10\n", encoding="utf-8")
    (sub / "ignored.txt").write_text("excluded\n", encoding="utf-8")
    (source_dir / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {
                    "default": {"packages": {"linux-64": [{"pypi": "./"}]}}
                },
                "packages": [
                    {"pypi": "./", "name": "probe", "requires_python": ">=3.12"}
                ],
            }
        ),
        encoding="utf-8",
    )
    declaration = Environment.from_pixi(source_dir / "pyproject.toml")
    inputs = read_environment_inputs(declaration, platform="linux-64")
    scan_roots = ("src/probe",)
    membership = compute_source_membership(source_dir, scan_roots)
    pkg = LocalPackageSource(
        root=".",
        name="probe",
        version="0.1.0",
        files=("src/probe/__init__.py", "src/probe/sub/mod.py"),
        payloads=(
            SourcePayload(path="probe/__init__.py", source="src/probe/__init__.py"),
            SourcePayload(path="probe/sub/mod.py", source="src/probe/sub/mod.py"),
        ),
        scan_roots=scan_roots,
        membership_sha256=membership,
    )
    captured = capture_environment_source(inputs, (pkg,))
    target = write_prepared_environment(
        root / "cache",
        inputs,
        captured,
        wheels=(
            DerivedWheel(
                name="probe",
                version="0.1.0",
                source_root=".",
                source_digest="a" * 64,
                builder_digest=wheel_builder_digest("linux-64"),
                filename="probe.whl",
                sha256=hashlib.sha256(b"synthetic wheel").hexdigest(),
            ),
        ),
    )
    return source_dir, declaration, target


def test_cold_lookup_prefilters_manifest_lock_and_deduplicates_membership(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _NATIVE_LOOKUP_CACHE.clear()
    _source_dir, declaration, target = _create_package_source(tmp_path)
    cache_root = tmp_path / "cache"

    # Seed 10 stale native directories with same name/platform but different lock/manifest.
    for index in range(10):
        stale_code = cache_root / "targets" / f"{index:064x}"
        stale_code.mkdir()
        stale_source = target.source.model_copy(
            update={"selected_lock_sha256": f"{index:064x}"}
        )
        stale_target = target.model_copy(
            update={"source": stale_source, "code": stale_code}
        )
        (stale_code / NATIVE_BINDING_FILENAME).write_text(
            stale_target.model_dump_json()
        )

    # Seed 2 extra candidates that share manifest & pixi.lock hashes (different src/ files)
    # to test source_membership deduplication across matching candidates.
    for tag in ("0" * 63 + "a", "0" * 63 + "b"):
        alt_code = cache_root / "targets" / tag
        alt_code.mkdir()
        alt_source = target.source.model_copy(
            update={
                "files": tuple(
                    item.model_copy(update={"sha256": "f" * 64})
                    if item.path == "src/probe/__init__.py"
                    else item
                    for item in target.source.files
                )
            }
        )
        alt_target = target.model_copy(update={"source": alt_source, "code": alt_code})
        (alt_code / NATIVE_BINDING_FILENAME).write_text(alt_target.model_dump_json())

    match_calls = 0
    membership_calls = 0
    original_matches = native.source_matches
    original_membership = source_membership.source_membership

    def spy_matches(*args: object, **kwargs: object) -> bool:
        nonlocal match_calls
        match_calls += 1
        return original_matches(*args, **kwargs)  # type: ignore[arg-type]

    def spy_membership(
        root_arg: Path,
        scan_roots: tuple[str, ...],
        *,
        license_patterns: tuple[str, ...] = (),
    ) -> str:
        nonlocal membership_calls
        membership_calls += 1
        return original_membership(
            root_arg, scan_roots, license_patterns=license_patterns
        )

    monkeypatch.setattr(native, "source_matches", spy_matches)
    monkeypatch.setattr(source_membership, "source_membership", spy_membership)

    assert lookup_native_environment(declaration, cache_root=cache_root) == target
    # Only the 2 hash-matched mismatches + 1 real target reached source_matches (0 of 10 stale).
    assert match_calls <= 3
    # source_membership ran at most once across all candidates in the lookup!
    assert membership_calls == 1

    # Second call hits _NATIVE_LOOKUP_CACHE with zero read_environment_inputs/source_matches.
    monkeypatch.setattr(
        native,
        "read_environment_inputs",
        lambda *_a, **_kw: pytest.fail("Warm hit re-parsed manifest/lock"),
    )
    monkeypatch.setattr(
        native,
        "source_matches",
        lambda *_a, **_kw: pytest.fail("Warm hit re-ran source_matches"),
    )
    assert lookup_native_environment(declaration, cache_root=cache_root) == target


def test_lookup_cache_invalidates_on_every_source_mutation_and_preserves_pycache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _NATIVE_LOOKUP_CACHE.clear()
    parent_dir = tmp_path / "workspace"
    parent_dir.mkdir()
    source_dir, declaration, target = _create_package_source(
        tmp_path, parent_dir=parent_dir
    )
    cache_root = tmp_path / "cache"

    # Warm the cache.
    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # 1. Creating __pycache__ misses once cleanly, then subsequent .pyc creation hits.
    pycache = source_dir / "src/probe/__pycache__"
    pycache.mkdir()
    (pycache / "a.pyc").write_bytes(b"pyc-a")
    assert lookup_native_environment(declaration, cache_root=cache_root) == target
    (pycache / "b.pyc").write_bytes(b"pyc-b")
    with patch.object(
        native,
        "read_environment_inputs",
        side_effect=AssertionError("pyc inside existing __pycache__ missed cache"),
    ):
        assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # 2. Same-tick same-size edit to nested source file.
    mod = source_dir / "src/probe/sub/mod.py"
    orig_mod = mod.read_bytes()
    mod.write_bytes(b"sub = 99\n")
    assert len(mod.read_bytes()) == len(orig_mod)
    with pytest.raises(ValueError, match="prepare explicitly"):
        lookup_native_environment(declaration, cache_root=cache_root)
    mod.write_bytes(orig_mod)
    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # 3. Adding and deleting an excluded file in a nested subdirectory.
    added_ignored = source_dir / "src/probe/sub/ignored-added.txt"
    added_ignored.write_text("new excluded", encoding="utf-8")
    with pytest.raises(ValueError, match="prepare explicitly"):
        lookup_native_environment(declaration, cache_root=cache_root)
    added_ignored.unlink()
    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # 4. Same-tick unlink + symlink replacement of excluded file in nested subdir.
    ignored = source_dir / "src/probe/sub/ignored.txt"
    ignored_bytes = ignored.read_bytes()
    ignored.unlink()
    ignored.symlink_to(mod)
    with pytest.raises(ValueError, match="prepare explicitly"):
        lookup_native_environment(declaration, cache_root=cache_root)
    ignored.unlink()
    ignored.write_bytes(ignored_bytes)
    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # 5. Executable permission change (chmod) on activate.sh.
    act = source_dir / "activate.sh"
    act.chmod(0o755)
    with pytest.raises(ValueError, match="prepare explicitly"):
        lookup_native_environment(declaration, cache_root=cache_root)
    act.chmod(0o644)
    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # 6. Same-tick same-size edit to pyproject.toml and pixi.lock.
    manifest = source_dir / "pyproject.toml"
    orig_manifest = manifest.read_bytes()
    manifest.write_bytes(orig_manifest.replace(b'name="probe"', b'name="other"'))
    with pytest.raises(ValueError, match="prepare explicitly"):
        lookup_native_environment(declaration, cache_root=cache_root)
    manifest.write_bytes(orig_manifest)
    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    lockfile = source_dir / "pixi.lock"
    orig_lock = lockfile.read_bytes()
    lockfile.write_bytes(orig_lock.replace(b"probe", b"other"))
    with pytest.raises(ValueError, match="prepare explicitly"):
        lookup_native_environment(declaration, cache_root=cache_root)
    lockfile.write_bytes(orig_lock)
    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # 7. Parent .gitignore/.hgignore creation outside package root.
    for ignore_name in (".gitignore", ".hgignore"):
        parent_ignore = parent_dir / ignore_name
        parent_ignore.write_text("*.tmp\n", encoding="utf-8")
        try:
            with pytest.raises(ValueError, match="prepare explicitly"):
                lookup_native_environment(declaration, cache_root=cache_root)
        finally:
            parent_ignore.unlink()
        assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # 8. Symlink on declaration.manifest or declaration.manifest.parent must never bypass source.py:111-116.
    manifest_bytes = manifest.read_bytes()
    decoy_manifest = tmp_path / "decoy-pyproject.toml"
    decoy_manifest.write_bytes(manifest_bytes)
    manifest.unlink()
    manifest.symlink_to(decoy_manifest)
    with pytest.raises(ValueError, match="symbolic links"):
        lookup_native_environment(declaration, cache_root=cache_root)
    manifest.unlink()
    manifest.write_bytes(manifest_bytes)
    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    real_source = tmp_path / "real-source-moved"
    source_dir.rename(real_source)
    source_dir.symlink_to(real_source)
    with pytest.raises(ValueError, match="resolved and free of symbolic links"):
        lookup_native_environment(declaration, cache_root=cache_root)
    source_dir.unlink()
    real_source.rename(source_dir)
    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # 9. Workspace binding / activation / prefix mutations.
    activation_sidecar = target.workspace / NATIVE_ACTIVATION_FILENAME
    decoy_act = tmp_path / "decoy-act.json"
    decoy_act.write_text("{}", encoding="utf-8")
    activation_sidecar.symlink_to(decoy_act)
    # Cache misses cleanly (lookup_native_environment still returns target; PreparedCommandEnvironment rejects symlink).
    with patch.object(
        native,
        "read_environment_inputs",
        wraps=read_environment_inputs,
    ) as spy_read:
        assert lookup_native_environment(declaration, cache_root=cache_root) == target
        assert spy_read.call_count == 1
    activation_sidecar.unlink()
    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    moved_prefix = tmp_path / "moved-prefix"
    target.prefix.rename(moved_prefix)
    with pytest.raises(ValueError, match="unavailable|prepare explicitly"):
        lookup_native_environment(declaration, cache_root=cache_root)
    moved_prefix.rename(target.prefix)
    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # 10. _wheel_builder BACKEND_SCRIPT / HATCH_VERSION changes invalidate immediately.
    custom_backend = tmp_path / "custom_backend.py"
    custom_backend.write_text("# changed\n", encoding="utf-8")
    with monkeypatch.context() as mp:
        mp.setattr(
            "artisan.execution.environments._wheel_builder.BACKEND_SCRIPT",
            custom_backend,
        )
        with pytest.raises(ValueError, match="prepare explicitly"):
            lookup_native_environment(declaration, cache_root=cache_root)
    with monkeypatch.context() as mp:
        mp.setattr(
            "artisan.execution.environments._wheel_builder.HATCH_VERSION", "9.9.9"
        )
        with pytest.raises(ValueError, match="prepare explicitly"):
            lookup_native_environment(declaration, cache_root=cache_root)
    assert lookup_native_environment(declaration, cache_root=cache_root) == target


def test_lookup_bypasses_cache_for_traversable_resources(tmp_path: Path) -> None:
    _NATIVE_LOOKUP_CACHE.clear()
    src = tmp_path / "zip-src"
    src.mkdir()
    (src / "pixi.toml").write_text(
        '[workspace]\nname="zip-ex"\nplatforms=["linux-64"]\n', encoding="utf-8"
    )
    (src / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {"default": {"packages": {"linux-64": []}}},
                "packages": [],
            }
        ),
        encoding="utf-8",
    )
    declaration = Environment.from_pixi(src / "pixi.toml")
    inputs = read_environment_inputs(declaration, platform="linux-64")
    captured = capture_environment_source(inputs)
    cache_root = tmp_path / "cache"
    target = write_prepared_environment(cache_root, inputs, captured)

    archive = tmp_path / "pkg.zip"
    with ZipFile(archive, "w") as zf:
        for fname in ("pixi.toml", "pixi.lock"):
            zf.write(src / fname, f"bundle/{fname}")
    with ZipFile(archive) as zf:
        zip_decl = Environment.from_pixi(ZipPath(zf, "bundle/pixi.toml"))
        assert lookup_native_environment(zip_decl, cache_root=cache_root) == target
    assert len(_NATIVE_LOOKUP_CACHE) == 0


def test_lookup_cache_is_bounded_and_thread_safe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _NATIVE_LOOKUP_CACHE.clear()
    monkeypatch.setattr(native, "_MAX_LOOKUP_CACHE", 4)
    targets = []
    for idx in range(6):
        _, decl, target = _create_package_source(tmp_path / f"case-{idx}")
        targets.append((decl, target, tmp_path / f"case-{idx}/cache"))
        assert (
            lookup_native_environment(decl, cache_root=tmp_path / f"case-{idx}/cache")
            == target
        )
    assert len(_NATIVE_LOOKUP_CACHE) == 4

    # Concurrent multi-threaded lookups on the retained entries must succeed cleanly.
    errors: list[BaseException] = []
    decl, target, cache_root = targets[-1]

    def worker() -> None:
        try:
            for _ in range(25):
                assert lookup_native_environment(decl, cache_root=cache_root) == target
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not errors
    assert source_matches is not None
    assert os.path.isdir(target.prefix)


def test_lookup_cache_hits_when_unselected_wheel_in_subdir_changes(
    tmp_path: Path,
) -> None:
    _NATIVE_LOOKUP_CACHE.clear()
    source_dir = tmp_path / "multi-env"
    wheels_dir = source_dir / "wheels"
    wheels_dir.mkdir(parents=True)
    unselected = wheels_dir / "other-1.0-py3-none-any.whl"
    unselected.write_bytes(b"original unselected wheel")
    (source_dir / "pixi.toml").write_text(
        '[workspace]\nname="multi"\nplatforms=["linux-64"]\n'
        '[environments]\nenv-a=[]\nenv-b=["b"]\n'
        '[feature.b.pypi-dependencies]\nother={path="wheels/other-1.0-py3-none-any.whl"}\n',
        encoding="utf-8",
    )
    (source_dir / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {
                    "env-a": {"packages": {"linux-64": []}},
                    "env-b": {
                        "packages": {
                            "linux-64": [
                                {"pypi": "./wheels/other-1.0-py3-none-any.whl"}
                            ]
                        }
                    },
                },
                "packages": [
                    {
                        "pypi": "./wheels/other-1.0-py3-none-any.whl",
                        "name": "other",
                        "version": "1.0",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    declaration = Environment.from_pixi(source_dir / "pixi.toml", name="env-a")
    inputs = read_environment_inputs(declaration, platform="linux-64")
    captured = capture_environment_source(inputs)
    assert captured.source.placeholders == ("wheels/other-1.0-py3-none-any.whl",)
    cache_root = tmp_path / "cache"
    target = write_prepared_environment(cache_root, inputs, captured)

    assert lookup_native_environment(declaration, cache_root=cache_root) == target
    unselected.write_bytes(b"mutated unselected wheel bytes")
    with patch.object(
        native,
        "read_environment_inputs",
        side_effect=AssertionError("unselected wheel mutation missed lookup cache"),
    ):
        assert lookup_native_environment(declaration, cache_root=cache_root) == target


def test_cached_lookup_marks_entries_in_use_before_checking_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _NATIVE_LOOKUP_CACHE.clear()
    _source_dir, declaration, target = _create_package_source(tmp_path)
    cache_root = tmp_path / "cache"
    lookup_native_environment(declaration, cache_root=cache_root)
    events: list[str] = []
    monkeypatch.setattr(
        native, "use_native_environment", lambda _: events.append("use")
    )
    monkeypatch.setattr(
        native._LookupValidationSnapshot,
        "is_valid",
        lambda _: events.append("check") or True,
    )
    assert lookup_native_environment(declaration, cache_root=cache_root) == target
    assert events == ["use", "check"]


def test_lookup_cache_hits_warm_on_inplace_and_cold_on_atomic_readme_edit(
    tmp_path: Path,
) -> None:
    _NATIVE_LOOKUP_CACHE.clear()
    source_dir = tmp_path / "readme-pkg"
    (source_dir / "src/probe").mkdir(parents=True)
    (source_dir / ".gitignore").write_text("__pycache__/\n", encoding="utf-8")
    (source_dir / "src/probe/__init__.py").write_text("value = 1\n", encoding="utf-8")
    readme = source_dir / "README.md"
    readme.write_text("# Original README\n", encoding="utf-8")
    (source_dir / "pyproject.toml").write_text(
        '[project]\nname="probe"\nversion="0.1.0"\nreadme="README.md"\n'
        'requires-python=">=3.12"\n'
        '[build-system]\nrequires=["hatchling==1.31.0"]\nbuild-backend="hatchling.build"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["src/probe"]\n'
        '[tool.pixi.workspace]\nname="probe"\nplatforms=["linux-64"]\n',
        encoding="utf-8",
    )
    (source_dir / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {
                    "default": {"packages": {"linux-64": [{"pypi": "./"}]}}
                },
                "packages": [
                    {"pypi": "./", "name": "probe", "requires_python": ">=3.12"}
                ],
            }
        ),
        encoding="utf-8",
    )
    declaration = Environment.from_pixi(source_dir / "pyproject.toml")
    inputs = read_environment_inputs(declaration, platform="linux-64")
    pkg = LocalPackageSource(
        root=".",
        name="probe",
        version="0.1.0",
        files=(".gitignore", "src/probe/__init__.py"),
        payloads=(
            SourcePayload(path="probe/__init__.py", source="src/probe/__init__.py"),
        ),
        scan_roots=("src/probe",),
        membership_sha256=compute_source_membership(source_dir, ("src/probe",)),
        readme_placeholder="README.md",
    )
    captured = capture_environment_source(inputs, (pkg,))
    cache_root = tmp_path / "cache"
    target = write_prepared_environment(
        cache_root,
        inputs,
        captured,
        wheels=(
            DerivedWheel(
                name="probe",
                version="0.1.0",
                source_root=".",
                source_digest="a" * 64,
                builder_digest=wheel_builder_digest("linux-64"),
                filename="probe.whl",
                sha256=hashlib.sha256(b"synthetic wheel").hexdigest(),
            ),
        ),
    )

    # 1. Warm the in-process stat-validated lookup cache.
    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # 2. In-place README edit must hit the warm lookup cache without re-reading inputs.
    readme.write_text("# In-place edited README with more lines\n\nStill cached!\n")
    with (
        patch.object(
            native,
            "read_environment_inputs",
            side_effect=AssertionError("in-place README edit missed warm cache"),
        ),
        patch.object(
            native,
            "source_matches",
            side_effect=AssertionError("in-place README edit ran source_matches"),
        ),
    ):
        assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # 3. Atomic-rename README edit updates directory mtime (invalidating warm cache)
    #    and must still match via cold lookup with identical target & digest.
    tmp_readme = source_dir / "README.md.tmp"
    tmp_readme.write_text("# Atomically replaced README\n", encoding="utf-8")
    tmp_readme.replace(readme)
    with patch.object(
        native, "read_environment_inputs", wraps=read_environment_inputs
    ) as spy_read:
        resolved = lookup_native_environment(declaration, cache_root=cache_root)
        assert resolved == target
        assert resolved.digest == target.digest
        assert spy_read.call_count == 1
