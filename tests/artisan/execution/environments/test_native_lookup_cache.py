"""Native lookup prefiltering, membership deduplication, and invalidation."""

from __future__ import annotations

import hashlib
import json
import os
import sys
import threading
from pathlib import Path
from zipfile import Path as ZipPath
from zipfile import ZipFile

import pytest
from fixtures.prepared_layout import write_prepared_environment

from artisan.execution.environments import local_packages, native
from artisan.execution.environments.local_packages import (
    source_matches,
    source_tree_fingerprint,
)
from artisan.execution.environments.native import lookup_native_environment
from artisan.execution.environments.source import (
    capture_environment_source,
    read_environment_inputs,
)
from artisan.schemas.execution.prepared_environment import (
    NATIVE_BINDING_FILENAME,
    DerivedWheel,
    LocalPackageSource,
    PreparedNativeEnvironment,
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
        '[build-system]\nrequires=["hatchling"]\nbuild-backend="hatchling.build"\n'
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
    pkg = LocalPackageSource(
        root=".",
        name="probe",
        version="0.1.0",
        top_level_modules=("probe",),
        source_fingerprint=source_tree_fingerprint(
            source_dir, exclude_root_manifest=True
        ),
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
                filename="probe.whl",
                sha256=hashlib.sha256(b"synthetic wheel").hexdigest(),
            ),
        ),
    )
    return source_dir, declaration, target


def test_lookup_prefilters_manifest_lock_and_deduplicates_membership(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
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

    # Seed 2 extra candidates that share manifest & pixi.lock hashes (different source fingerprints)
    # to test source_tree_fingerprint deduplication across matching candidates.
    for tag in ("0" * 63 + "a", "0" * 63 + "b"):
        alt_code = cache_root / "targets" / tag
        alt_code.mkdir()
        alt_source = target.source.model_copy(
            update={
                "packages": (
                    target.source.packages[0].model_copy(
                        update={"source_fingerprint": "f" * 64}
                    ),
                )
            }
        )
        alt_target = target.model_copy(update={"source": alt_source, "code": alt_code})
        (alt_code / NATIVE_BINDING_FILENAME).write_text(alt_target.model_dump_json())

    match_calls = 0
    fingerprint_calls = 0
    original_matches = native.source_matches
    original_fingerprint = local_packages.source_tree_fingerprint

    def spy_matches(*args: object, **kwargs: object) -> bool:
        nonlocal match_calls
        match_calls += 1
        return original_matches(*args, **kwargs)  # type: ignore[arg-type]

    def spy_fingerprint(
        root_arg: Path,
        *,
        ignored_readme: str | None = None,
        exclude_root_manifest: bool = True,
    ) -> str:
        nonlocal fingerprint_calls
        fingerprint_calls += 1
        return original_fingerprint(
            root_arg,
            ignored_readme=ignored_readme,
            exclude_root_manifest=exclude_root_manifest,
        )

    monkeypatch.setattr(native, "source_matches", spy_matches)
    monkeypatch.setattr(local_packages, "source_tree_fingerprint", spy_fingerprint)

    assert lookup_native_environment(declaration, cache_root=cache_root) == target
    # Only the 2 hash-matched mismatches + 1 real target reached source_matches (0 of 10 stale).
    assert match_calls <= 3
    # source_tree_fingerprint ran at most once across all candidates in the lookup!
    assert fingerprint_calls == 1


def test_lookup_invalidates_on_every_source_mutation_and_preserves_pycache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    parent_dir = tmp_path / "workspace"
    parent_dir.mkdir()
    source_dir, declaration, target = _create_package_source(
        tmp_path, parent_dir=parent_dir
    )
    cache_root = tmp_path / "cache"

    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # 1. Creating __pycache__ and .pyc files preserves lookup match.
    pycache = source_dir / "src/probe/__pycache__"
    pycache.mkdir()
    (pycache / "a.pyc").write_bytes(b"pyc-a")
    assert lookup_native_environment(declaration, cache_root=cache_root) == target
    (pycache / "b.pyc").write_bytes(b"pyc-b")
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

    # 7. Parent .gitignore/.hgignore outside package root does NOT reject lookup.
    for ignore_name in (".gitignore", ".hgignore"):
        parent_ignore = parent_dir / ignore_name
        parent_ignore.write_text("*.tmp\n", encoding="utf-8")
        try:
            assert (
                lookup_native_environment(declaration, cache_root=cache_root) == target
            )
        finally:
            parent_ignore.unlink()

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

    # 9. Missing prefix fails lookup cleanly.
    moved_prefix = tmp_path / "moved-prefix"
    target.prefix.rename(moved_prefix)
    with pytest.raises(ValueError, match="unavailable|prepare explicitly"):
        lookup_native_environment(declaration, cache_root=cache_root)
    moved_prefix.rename(target.prefix)
    assert lookup_native_environment(declaration, cache_root=cache_root) == target


def test_lookup_supports_traversable_resources(tmp_path: Path) -> None:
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


def test_lookup_is_thread_safe(tmp_path: Path) -> None:
    _, decl, target = _create_package_source(tmp_path / "case")
    cache_root = tmp_path / "case/cache"

    errors: list[BaseException] = []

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


def test_lookup_matches_when_unselected_wheel_in_subdir_changes(
    tmp_path: Path,
) -> None:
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
    assert lookup_native_environment(declaration, cache_root=cache_root) == target


def test_lookup_matches_across_inplace_and_atomic_readme_edits(
    tmp_path: Path,
) -> None:
    source_dir = tmp_path / "readme-pkg"
    (source_dir / "src/probe").mkdir(parents=True)
    (source_dir / ".gitignore").write_text("__pycache__/\n", encoding="utf-8")
    (source_dir / "src/probe/__init__.py").write_text("value = 1\n", encoding="utf-8")
    readme = source_dir / "README.md"
    readme.write_text("# Original README\n", encoding="utf-8")
    (source_dir / "pyproject.toml").write_text(
        '[project]\nname="probe"\nversion="0.1.0"\nreadme="README.md"\n'
        'requires-python=">=3.12"\n'
        '[build-system]\nrequires=["hatchling"]\nbuild-backend="hatchling.build"\n'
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
        top_level_modules=("probe",),
        source_fingerprint=source_tree_fingerprint(
            source_dir, ignored_readme="README.md", exclude_root_manifest=True
        ),
        ignored_readme="README.md",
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
                filename="probe.whl",
                sha256=hashlib.sha256(b"synthetic wheel").hexdigest(),
            ),
        ),
    )

    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # In-place README edit preserves lookup target and digest.
    readme.write_text("# In-place edited README with more lines\n\nStill cached!\n")
    resolved_inplace = lookup_native_environment(declaration, cache_root=cache_root)
    assert resolved_inplace == target
    assert resolved_inplace.digest == target.digest

    # Atomic-rename README edit also preserves lookup target and digest.
    tmp_readme = source_dir / "README.md.tmp"
    tmp_readme.write_text("# Atomically replaced README\n", encoding="utf-8")
    tmp_readme.replace(readme)
    resolved_atomic = lookup_native_environment(declaration, cache_root=cache_root)
    assert resolved_atomic == target
    assert resolved_atomic.digest == target.digest
