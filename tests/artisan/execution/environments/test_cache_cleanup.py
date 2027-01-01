"""Cleanup removes only unused entries and never one that a process relies on."""

from __future__ import annotations

import errno
import json
import logging
import os
import signal
import subprocess
import sys
import textwrap
import time
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import pytest

from artisan.execution.environments import cache_cleanup
from artisan.execution.environments.cache_cleanup import (
    PruneResult,
    prune_environments,
    remove_unused_environments,
)
from artisan.execution.environments.cache_entries import (
    delete_from_trash,
    move_to_trash,
    read_last_use,
    use_entry,
    use_file,
)
from artisan.execution.environments.container_runtime import DockerRuntime
from artisan.schemas.execution.container_environment import PreparedOCIEnvironment
from artisan.schemas.execution.prepared_environment import (
    NATIVE_BINDING_FILENAME,
    NATIVE_DEPENDENCIES_FILENAME,
    EnvironmentSource,
    PreparedNativeEnvironment,
)

DAY = 24 * 60 * 60
RESET_TIME = 315532800


@pytest.fixture
def root(tmp_path: Path) -> Path:
    result = tmp_path / "cache"
    result.mkdir()
    return result


def _entry(root: Path, kind: str, digit: str, *, days_unused: float | None) -> Path:
    entry = root / kind / (digit * 64)
    entry.mkdir(parents=True)
    (entry / "payload").write_text("content")
    entry.with_name(f".{entry.name}.lock").touch()
    if days_unused is not None:
        use_file(entry).write_text(f"{int(time.time() - days_unused * DAY):010d}\n")
    return entry


def _dependencies(root: Path, digit: str, *, days_unused: float | None) -> Path:
    entry = _entry(root, "deps", digit, days_unused=days_unused)
    (entry / NATIVE_DEPENDENCIES_FILENAME).write_text("{}")
    return entry


def _target(
    root: Path, digit: str, dependencies: Path, *, days_unused: float | None
) -> Path:
    entry = _entry(root, "targets", digit, days_unused=days_unused)
    record = PreparedNativeEnvironment(
        source=EnvironmentSource(
            manifest_name="pixi.toml",
            name="default",
            selected_manifest_sha256="b" * 64,
            selected_lock_sha256="a" * 64,
        ),
        platform="linux-64",
        workspace=dependencies,
        prefix=dependencies / ".pixi/envs/default",
        code=entry,
    )
    (entry / NATIVE_BINDING_FILENAME).write_text(record.model_dump_json())
    return entry


def _snapshot(root: Path) -> dict[str, bytes | None]:
    return {
        str(path.relative_to(root)): path.read_bytes() if path.is_file() else None
        for path in root.rglob("*")
    }


def _python(program: str, *arguments: object) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [sys.executable, "-c", textwrap.dedent(program), *map(str, arguments)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )


@pytest.mark.parametrize("kind", ["targets", "deps", "sif-images", "wheels"])
def test_prune_removes_expired_entries_and_keeps_their_lock_files(
    root: Path, kind: str
) -> None:
    expired = _entry(root, kind, "a", days_unused=15)
    recent = _entry(root, kind, "b", days_unused=13)

    result = prune_environments(root)

    assert result.removed == (f"{kind}/{expired.name}",)
    assert result.kept == (f"{kind}/{recent.name}",)
    assert not expired.exists()
    assert (recent / "payload").read_text() == "content"
    assert use_file(expired).exists()
    assert expired.with_name(f".{expired.name}.lock").exists()
    assert list((root / "trash").iterdir()) == []


def test_prune_honors_maximum_age(root: Path) -> None:
    _entry(root, "sif-images", "a", days_unused=3)
    assert prune_environments(root, older_than=timedelta(days=4)).removed == ()
    assert len(prune_environments(root, older_than=timedelta(days=2)).removed) == 1


def test_prune_ignores_reset_file_times(root: Path) -> None:
    entry = _entry(root, "targets", "a", days_unused=0)
    for path in (entry, entry / "payload", use_file(entry)):
        os.utime(path, (RESET_TIME, RESET_TIME))

    assert prune_environments(root).removed == ()


@pytest.mark.parametrize("text", [None, "", "a long text that is not a time"])
def test_prune_starts_the_age_of_an_entry_without_readable_use(
    root: Path, text: str | None
) -> None:
    entry = _entry(root, "targets", "a", days_unused=None)
    if text is not None:
        use_file(entry).write_text(text)

    result = prune_environments(root, older_than=timedelta(0))

    assert result.removed == ()
    assert result.kept == (f"targets/{entry.name}",)
    with use_file(entry).open("rb") as stream:
        recorded = read_last_use(stream.fileno())
    assert recorded is not None
    assert time.time() - recorded < 60


def test_prune_dry_run_changes_nothing(root: Path) -> None:
    dependencies = _dependencies(root, "a", days_unused=20)
    target = _target(root, "b", dependencies, days_unused=20)
    unmarked = _entry(root, "sif-images", "c", days_unused=None)
    retired = _entry(root, "native", "d", days_unused=None)
    before = _snapshot(root)

    result = prune_environments(root, dry_run=True, retired=True)

    assert _snapshot(root) == before
    assert result.kept == (f"sif-images/{unmarked.name}",)
    assert result.removed == tuple(
        f"{entry.parent.name}/{entry.name}" for entry in (target, dependencies, retired)
    )
    assert result.freed_bytes
    applied = prune_environments(root, retired=True)
    assert (applied.removed, applied.freed_bytes) == (
        result.removed,
        result.freed_bytes,
    )


def test_prune_skips_entry_used_by_another_process(root: Path) -> None:
    entry = _entry(root, "targets", "a", days_unused=20)
    program = """
        import sys
        from pathlib import Path
        from artisan.execution.environments.cache_entries import use_entry, use_file
        entry = Path(sys.argv[1])
        use_entry(entry)
        use_file(entry).write_text("0000000001\\n")
        print("held", flush=True)
        sys.stdin.read()
    """
    with _python(program, entry) as user:
        assert user.stdout is not None
        assert user.stdout.readline() == "held\n"
        result = prune_environments(root)
        assert result.in_use == (f"targets/{entry.name}",)
        assert entry.exists()
        user.kill()
        user.wait(timeout=10)
    assert prune_environments(root).removed == (f"targets/{entry.name}",)


def test_prune_skips_entry_used_by_this_process(root: Path) -> None:
    entry = _entry(root, "deps", "a", days_unused=None)
    use_entry(entry)
    use_file(entry).write_text("0000000001\n")

    result = prune_environments(root)

    assert result.in_use == (f"deps/{entry.name}",)
    assert entry.exists()


def test_prune_keeps_dependencies_until_their_last_target_is_gone(root: Path) -> None:
    dependencies = _dependencies(root, "a", days_unused=20)
    _target(root, "b", dependencies, days_unused=20)
    last = _target(root, "c", dependencies, days_unused=1)

    result = prune_environments(root)
    assert result.removed == (f"targets/{'b' * 64}",)
    assert dependencies.exists()

    use_file(last).write_text("0000000001\n")
    result = prune_environments(root)
    assert result.removed == (f"targets/{last.name}", f"deps/{dependencies.name}")


def test_prune_labels_targets_deps_and_sif_entries_in_text_output(
    root: Path, oci: PreparedOCIEnvironment
) -> None:
    from artisan.schemas.execution.container_environment import (
        ContainerLauncherIdentity,
        OCIDerivation,
        PreparedSIFEnvironment,
    )
    from artisan.schemas.execution.prepared_environment import PreparedDependencies

    dependencies = _dependencies(root, "a", days_unused=20)
    (dependencies / NATIVE_DEPENDENCIES_FILENAME).write_text(
        PreparedDependencies(
            name="default",
            manifest_name="pyproject.toml",
            platform="linux-64",
            workspace=dependencies,
            prefix=dependencies / ".pixi/envs/default",
        ).model_dump_json()
    )
    target = _target(root, "b", dependencies, days_unused=20)
    sif_entry = _entry(root, "sif-images", "c", days_unused=20)
    sif_file = sif_entry / "environment.sif"
    sif_file.write_bytes(b"sif")
    (sif_entry / "binding.json").write_text(
        PreparedSIFEnvironment(
            oci=oci,
            derivation=OCIDerivation(
                source_image_id=oci.image_id,
                source_config_sha256="1" * 64,
                rootfs_sha256="2" * 64,
                flattened_image_id="sha256:" + "3" * 64,
                archive_sha256="4" * 64,
            ),
            sif=sif_file,
            sha256="5" * 64,
            build_runtime=ContainerLauncherIdentity(kind="apptainer", version="1.3"),
        ).model_dump_json()
    )
    unlabelled = _entry(root, "targets", "d", days_unused=20)

    dry = prune_environments(root, dry_run=True)
    text = dry.format_text()
    assert f"  targets/{target.name} (pixi.toml:default)" in text
    assert f"  deps/{dependencies.name} (pyproject.toml:default)" in text
    assert (
        f"  sif-images/{sif_entry.name} "
        f"({oci.native.source.manifest_name}:{oci.native.source.name})" in text
    )
    assert f"  targets/{unlabelled.name}\n" in text

    applied = prune_environments(root)
    assert applied.entry_labels == dry.entry_labels
    assert applied.format_text().splitlines()[1:] == text.splitlines()[1:]


@pytest.mark.parametrize("record", ["", "{", "[]", "{}", '{"workspace": 3}'])
def test_prune_keeps_dependencies_when_a_target_record_is_unreadable(
    root: Path, record: str
) -> None:
    dependencies = _dependencies(root, "a", days_unused=20)
    unreadable = _entry(root, "targets", "b", days_unused=1)
    (unreadable / NATIVE_BINDING_FILENAME).write_text(record)

    assert prune_environments(root).kept == (
        f"targets/{unreadable.name}",
        f"deps/{dependencies.name}",
    )


def test_prune_ignores_references_of_incomplete_targets(root: Path) -> None:
    dependencies = _dependencies(root, "a", days_unused=20)
    _entry(root, "targets", "b", days_unused=1)

    assert prune_environments(root).removed == (f"deps/{dependencies.name}",)


def test_prune_sees_target_prepared_after_targets_were_checked(root: Path) -> None:
    dependencies = _dependencies(root, "a", days_unused=20)

    def prepare_then_read(descriptor: int) -> int | None:
        if not (root / "targets").exists():
            _target(root, "b", dependencies, days_unused=0)
        return read_last_use(descriptor)

    with patch.object(cache_cleanup, "read_last_use", prepare_then_read):
        result = prune_environments(root)

    assert result.removed == ()
    assert dependencies.exists()


def test_interrupted_prune_is_finished_by_the_next_one(root: Path) -> None:
    entries = [_entry(root, "sif-images", digit, days_unused=20) for digit in "ab"]
    with (
        patch.object(cache_cleanup, "delete_from_trash", side_effect=KeyboardInterrupt),
        pytest.raises(KeyboardInterrupt),
    ):
        prune_environments(root)
    assert not any(entry.exists() for entry in entries)
    assert len(list((root / "trash").iterdir())) == 2

    result = prune_environments(root)

    assert len(result.removed) == 2
    assert all(name.startswith("trash/") for name in result.removed)
    assert list((root / "trash").iterdir()) == []


def test_killed_prune_is_finished_by_the_next_one(root: Path) -> None:
    entry = _entry(root, "targets", "a", days_unused=20)
    program = """
        import os, signal, sys
        from pathlib import Path
        from artisan.execution.environments import cache_cleanup
        cache_cleanup.delete_from_trash = lambda path: os.kill(os.getpid(), signal.SIGKILL)
        cache_cleanup.prune_environments(Path(sys.argv[1]))
    """
    with _python(program, root) as pruner:
        assert pruner.wait(timeout=30) == -signal.SIGKILL
    assert not entry.exists()
    assert len(list((root / "trash").iterdir())) == 1

    assert len(prune_environments(root).removed) == 1
    assert list((root / "trash").iterdir()) == []


def test_prune_leaves_unknown_names_alone(root: Path) -> None:
    _entry(root, "targets", "a", days_unused=20)
    for name in ("targets/notes", "targets/" + "A" * 64, "targets/" + "a" * 63):
        (root / name).mkdir()
    for name in ("oci", "modal", "scratch"):
        (root / name / ("b" * 64)).mkdir(parents=True)
    (root / "trash").mkdir()
    (root / "trash/mine").mkdir()
    before = _snapshot(root)

    result = prune_environments(root, older_than=timedelta(0), retired=True)

    assert before.keys() - _snapshot(root).keys() == {
        f"targets/{'a' * 64}",
        f"targets/{'a' * 64}/payload",
    }
    assert [folder.name for folder in result.unrecognized] == ["scratch"]


def test_prune_does_not_follow_entry_links(root: Path, tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    link = root / "targets" / ("a" * 64)
    link.parent.mkdir()
    link.symlink_to(outside)
    use_file(link).write_text("0000000001\n")

    assert prune_environments(root).removed == ()
    assert link.is_symlink()


def test_prune_wrong_folder_changes_nothing(tmp_path: Path) -> None:
    project = tmp_path / "project"
    (project / ("a" * 64)).mkdir(parents=True)
    (project / "src/deps" / ("b" * 64)).mkdir(parents=True)
    missing = tmp_path / "missing"
    before = _snapshot(tmp_path)

    for folder in (project, missing):
        result = prune_environments(folder, older_than=timedelta(0), retired=True)
        assert result == PruneResult(cache_root=folder, dry_run=False)

    assert _snapshot(tmp_path) == before


def test_prune_retired_removes_only_earlier_layouts(root: Path) -> None:
    names = (
        "builders",
        "builders-v3",
        "command-witness",
        "native",
        "native-v2",
        "sif",
        "worker-qualification",
    )
    for name in names:
        _entry(root, name, "a", days_unused=None)
    current = _entry(root, "oci", "a", days_unused=None)
    (root / f"native/.{'b' * 64}.lock").touch()
    (root / "native-v2/notes").write_text("mine")

    untouched = prune_environments(root)
    assert untouched.removed == ()
    assert untouched.retired_folders == tuple(sorted(names))

    result = prune_environments(root, retired=True)

    assert set(result.removed) == {f"{name}/{'a' * 64}" for name in names}
    assert sorted(path.name for path in root.iterdir()) == [
        "native-v2",
        "oci",
        "trash",
    ]
    assert [path.name for path in (root / "native-v2").iterdir()] == ["notes"]
    assert (current / "payload").exists()


def test_prune_retired_skips_entry_being_prepared(root: Path) -> None:
    entry = _entry(root, "native", "a", days_unused=None)
    program = """
        import sys
        from pathlib import Path
        from artisan.execution.environments.preparation_lock import preparation_lock
        with preparation_lock(Path(sys.argv[1])):
            print("held", flush=True)
            sys.stdin.read()
    """
    with _python(program, entry) as preparer:
        assert preparer.stdout is not None
        assert preparer.stdout.readline() == "held\n"
        assert prune_environments(root, retired=True).in_use == (
            f"native/{entry.name}",
        )
    assert entry.exists()


def test_prune_retired_leaves_unrelated_empty_folder(root: Path) -> None:
    (root / "native").mkdir()
    prune_environments(root, retired=True)
    assert (root / "native").exists()


def test_freed_size_counts_only_files_without_links_elsewhere(
    root: Path, tmp_path: Path
) -> None:
    first = _entry(root, "sif-images", "a", days_unused=20)
    second = _entry(root, "sif-images", "b", days_unused=20)
    (first / "nested").mkdir()
    (first / "nested/alone").write_bytes(b"1" * 10_000)
    (first / "within").write_bytes(b"2" * 20_000)
    os.link(first / "within", second / "within")
    (first / "outside").write_bytes(b"3" * 40_000)
    os.link(first / "outside", tmp_path / "package")
    freed = (
        first,
        second,
        first / "payload",
        second / "payload",
        first / "nested",
        first / "nested/alone",
        first / "within",
    )
    expected = sum(path.stat().st_blocks * 512 for path in freed)

    assert prune_environments(root, dry_run=True).freed_bytes == expected
    assert prune_environments(root, measure=False, dry_run=True).freed_bytes is None
    assert prune_environments(root).freed_bytes == expected


def test_prune_measures_and_deletes_only_after_releasing_locks(root: Path) -> None:
    entry = _entry(root, "targets", "a", days_unused=20)
    locked: list[bool] = []

    def observe(*arguments: object) -> int:
        with cache_cleanup._exclusive_lock(use_file(entry), create=False) as lock:
            locked.append(lock is None)
        return 0

    with (
        patch.object(cache_cleanup, "_unshared_bytes", observe),
        patch.object(cache_cleanup, "delete_from_trash", observe),
    ):
        assert prune_environments(root).failures == ()
    assert locked == [False, False]


def test_prune_continues_past_an_entry_it_cannot_remove(root: Path) -> None:
    stuck = _entry(root, "targets", "a", days_unused=20)
    other = _entry(root, "targets", "b", days_unused=20)

    def move(entry: Path) -> Path:
        if entry == stuck:
            raise PermissionError(errno.EACCES, "Permission denied", str(entry))
        return move_to_trash(entry)

    with patch.object(cache_cleanup, "move_to_trash", move):
        result = prune_environments(root)

    assert result.removed == (f"targets/{other.name}",)
    assert len(result.failures) == 1
    assert result.failures[0].startswith(f"targets/{stuck.name}: ")
    assert stuck.exists()


def test_prune_read_only_cache_reports_failure(root: Path) -> None:
    entry = _entry(root, "targets", "a", days_unused=20)
    original = os.open

    def read_only(path: object, flags: int, *arguments: object, **options: object):
        if flags & os.O_ACCMODE != os.O_RDONLY:
            raise OSError(errno.EROFS, "Read-only file system", str(path))
        return original(path, flags, *arguments, **options)

    with patch.object(os, "open", read_only):
        result = prune_environments(root)

    assert result.removed == ()
    assert "Read-only file system" in result.failures[0]
    assert entry.exists()


def test_delete_from_trash_tolerates_concurrent_deletion(root: Path) -> None:
    for number in range(40):
        folder = root / f"tree/{number}/nested"
        folder.mkdir(parents=True)
        for name in range(40):
            (folder / str(name)).touch()
    program = """
        import sys
        from pathlib import Path
        from artisan.execution.environments.cache_entries import delete_from_trash
        print("ready", flush=True)
        sys.stdin.readline()
        delete_from_trash(Path(sys.argv[1]))
    """
    with (
        _python(program, root / "tree") as first,
        _python(program, root / "tree") as second,
    ):
        for process in (first, second):
            assert process.stdout is not None
            assert process.stdout.readline() == "ready\n"
        for process in (first, second):
            process.communicate("\n", timeout=30)
    assert (first.returncode, second.returncode) == (0, 0)
    assert not (root / "tree").exists()


def test_delete_from_trash_reports_other_errors(root: Path) -> None:
    (root / "file").touch()
    with (
        patch("os.unlink", side_effect=PermissionError("denied")),
        pytest.raises(PermissionError),
    ):
        delete_from_trash(root)


class TestAutomaticCleanup:
    """Cleanup after preparation is quiet, limited and never fails its caller."""

    def test_removes_only_expired_entries(
        self, root: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        expired = _entry(root, "targets", "a", days_unused=15)
        recent = _entry(root, "targets", "b", days_unused=13)
        retired = _entry(root, "native", "c", days_unused=None)
        receipt = _entry(root, "oci", "d", days_unused=None)

        with (
            caplog.at_level(logging.INFO, logger=cache_cleanup.__name__),
            patch.object(cache_cleanup, "_unshared_bytes", side_effect=AssertionError),
        ):
            remove_unused_environments(root)

        assert not expired.exists()
        assert all(entry.exists() for entry in (recent, retired, receipt))
        assert [record.levelno for record in caplog.records] == [logging.INFO]
        assert expired.name in caplog.text

    def test_logs_one_warning_when_cleanup_fails(
        self, root: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        with patch.object(
            cache_cleanup, "prune_environments", side_effect=RuntimeError("broken")
        ):
            remove_unused_environments(root)
        assert [record.levelno for record in caplog.records] == [logging.WARNING]

    def test_logs_one_warning_for_entries_it_cannot_remove(
        self, root: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        for digit in "ab":
            _entry(root, "targets", digit, days_unused=20)
        with patch.object(
            cache_cleanup, "move_to_trash", side_effect=PermissionError("denied")
        ):
            remove_unused_environments(root)
        assert [record.levelno for record in caplog.records] == [logging.WARNING]

    def test_missing_cache_is_not_created(self, tmp_path: Path) -> None:
        remove_unused_environments(tmp_path / "missing")
        assert list(tmp_path.iterdir()) == []


class TestImages:
    """Docker is a script that records its arguments and changes nothing."""

    @pytest.fixture
    def calls(self, tmp_path: Path, docker: DockerRuntime) -> Path:
        calls = tmp_path / "calls"
        docker.executable.write_text(
            textwrap.dedent(f"""\
                #!/bin/sh
                shift 2
                echo "$*" >> {calls}
                case "$1 $2" in
                  "info --format") echo synthetic-engine ;;
                  "image ls") /bin/cat {tmp_path}/images ;;
                  "image rm") test ! -e {tmp_path}/refuse || {{ echo "in use" >&2; exit 1; }} ;;
                  *) exit 2 ;;
                esac
            """)
        )
        return calls

    @staticmethod
    def _images(tmp_path: Path, *images: tuple[str, str]) -> None:
        lines = [f"{image_id} {name}\n" for image_id, name in images]
        (tmp_path / "images").write_text("".join(lines))

    @staticmethod
    def _receipt(root: Path, target: PreparedOCIEnvironment) -> Path:
        receipt = root / "oci" / ("c" * 64) / "binding.json"
        receipt.parent.mkdir(parents=True)
        receipt.write_text(target.model_dump_json())
        return receipt

    @staticmethod
    def _removals(calls: Path) -> list[str]:
        lines = calls.read_text().splitlines()
        return [line for line in lines if line.startswith("image rm")]

    def test_removes_images_with_expired_receipts(
        self,
        root: Path,
        tmp_path: Path,
        docker: DockerRuntime,
        calls: Path,
        oci: PreparedOCIEnvironment,
    ) -> None:
        receipt = self._receipt(root, oci)
        built = f"artisan-environment:{'c' * 64}"
        self._images(
            tmp_path,
            (oci.image_id, f"artisan-environment:{oci.payload_digest}"),
            ("sha256:" + "5" * 64, built),
            ("sha256:" + "6" * 64, "artisan-environment:other"),
            ("sha256:" + "7" * 64, "artisan-environment-base:base"),
            ("sha256:" + "8" * 64, "<none>:<none>"),
        )

        dry = prune_environments(
            root, older_than=timedelta(0), docker=docker, dry_run=True
        )
        assert self._removals(calls) == []
        assert receipt.exists()
        result = prune_environments(root, older_than=timedelta(0), docker=docker)

        assert self._removals(calls) == [f"image rm {oci.image_id} {built}"]
        assert dry.removed_images == result.removed_images == (oci.image_id, built)
        assert [image.name for image in result.untraced_images] == [
            "artisan-environment:other"
        ]
        assert result.removed == (f"oci/{'c' * 64}",)
        assert not receipt.parent.exists()
        assert "docker builder prune" in result.format_text()

    def test_keeps_receipt_when_docker_refuses(
        self,
        root: Path,
        tmp_path: Path,
        docker: DockerRuntime,
        calls: Path,
        oci: PreparedOCIEnvironment,
    ) -> None:
        receipt = self._receipt(root, oci)
        self._images(tmp_path, (oci.image_id, "<none>:<none>"))
        (tmp_path / "refuse").touch()

        result = prune_environments(root, older_than=timedelta(0), docker=docker)

        assert result.failures == (f"oci/{'c' * 64}: in use",)
        assert result.removed_images == ()
        assert receipt.exists()

    def test_age_ignores_reset_modified_time(
        self,
        root: Path,
        tmp_path: Path,
        docker: DockerRuntime,
        calls: Path,
        oci: PreparedOCIEnvironment,
    ) -> None:
        receipt = self._receipt(root, oci)
        os.utime(receipt, (RESET_TIME, RESET_TIME))
        self._images(tmp_path, (oci.image_id, "artisan-environment:traced"))

        result = prune_environments(root, docker=docker)

        assert self._removals(calls) == []
        assert receipt.exists()
        assert result.untraced_images == ()

    def test_removes_receipt_of_an_image_that_is_already_gone(
        self,
        root: Path,
        tmp_path: Path,
        docker: DockerRuntime,
        calls: Path,
        oci: PreparedOCIEnvironment,
    ) -> None:
        receipt = self._receipt(root, oci)
        self._images(tmp_path)

        prune_environments(root, older_than=timedelta(0), docker=docker)

        assert self._removals(calls) == []
        assert not receipt.exists()

    @pytest.mark.parametrize("content", ["other engine", "{"])
    def test_keeps_receipts_it_cannot_apply_to_this_engine(
        self,
        root: Path,
        tmp_path: Path,
        docker: DockerRuntime,
        calls: Path,
        oci: PreparedOCIEnvironment,
        content: str,
    ) -> None:
        receipt = self._receipt(root, oci)
        if content == "other engine":
            content = receipt.read_text().replace("synthetic-engine", content)
        receipt.write_text(content)
        self._images(tmp_path, (oci.image_id, "artisan-environment:unknown"))

        prune_environments(root, older_than=timedelta(0), docker=docker)

        assert self._removals(calls) == []
        assert receipt.exists()

    def test_unavailable_docker_removes_nothing(
        self, root: Path, docker: DockerRuntime
    ) -> None:
        entry = _entry(root, "targets", "a", days_unused=20)
        docker.executable.write_text("#!/bin/sh\nexit 1\n")
        with pytest.raises(subprocess.CalledProcessError):
            prune_environments(root, docker=docker)
        assert entry.exists()

    def test_prunes_legacy_oci_receipt_with_extra_package_fields(
        self,
        root: Path,
        tmp_path: Path,
        docker: DockerRuntime,
        calls: Path,
        oci: PreparedOCIEnvironment,
    ) -> None:
        receipt = self._receipt(root, oci)
        legacy = json.loads(receipt.read_text())
        legacy["native"]["source"]["packages"] = [
            {
                "root": ".",
                "name": "legacy",
                "version": "0.1.0",
                "top_level_modules": ["legacy"],
                "source_fingerprint": "a" * 64,
                "ignored_readme": "README.md",
            }
        ]
        receipt.write_text(json.dumps(legacy))
        self._images(
            tmp_path, (oci.image_id, f"artisan-environment:{oci.payload_digest}")
        )

        result = prune_environments(root, older_than=timedelta(0), docker=docker)

        assert result.failures == ()
        assert result.removed == (f"oci/{'c' * 64}",)
        assert self._removals(calls) == [f"image rm {oci.image_id}"]
        assert not receipt.parent.exists()


def test_prune_package_stat_preserves_live_or_referenced_and_removes_orphans(
    root: Path, tmp_path: Path
) -> None:
    stat_dir = root / "package-stat"
    stat_dir.mkdir(parents=True)
    live_dir = tmp_path / "live_pkg"
    live_dir.mkdir()
    deleted_dir_ref = tmp_path / "deleted_but_referenced"
    deleted_dir_orphan = tmp_path / "deleted_orphan"

    live_stat = stat_dir / ("1" * 64 + ".json")
    live_stat.write_text(
        json.dumps({"pkg_root": str(live_dir), "wheel_sha256": "a" * 64})
    )
    referenced_stat = stat_dir / ("2" * 64 + ".json")
    referenced_stat.write_text(
        json.dumps({"pkg_root": str(deleted_dir_ref), "wheel_sha256": "b" * 64})
    )
    orphan_stat = stat_dir / ("3" * 64 + ".json")
    orphan_stat.write_text(
        json.dumps({"pkg_root": str(deleted_dir_orphan), "wheel_sha256": "c" * 64})
    )
    corrupt_stat = stat_dir / ("4" * 64 + ".json")
    corrupt_stat.write_text("{not-json")

    # Keep a fresh target referencing wheel_sha256 = "b" * 64 (held in use so it survives older_than=0).
    deps = _dependencies(root, "e", days_unused=0)
    target_dir = _entry(root, "targets", "f", days_unused=0)
    (target_dir / NATIVE_BINDING_FILENAME).write_text(
        json.dumps(
            {
                "workspace": str(deps),
                "wheels": [{"sha256": "b" * 64}],
                "source": {"packages": [{"wheel_sha256": "b" * 64}]},
            }
        )
    )
    use_entry(target_dir)
    use_entry(deps)

    dry = prune_environments(root, older_than=timedelta(0), dry_run=True)
    assert set(dry.removed) == {
        f"package-stat/{orphan_stat.name}",
        f"package-stat/{corrupt_stat.name}",
    }
    assert set(dry.kept) >= {
        f"package-stat/{live_stat.name}",
        f"package-stat/{referenced_stat.name}",
    }
    assert dry.unrecognized == ()
    assert orphan_stat.exists()

    applied = prune_environments(root, older_than=timedelta(0))
    assert applied.removed == dry.removed
    assert applied.freed_bytes == dry.freed_bytes
    assert applied.unrecognized == ()
    assert live_stat.exists()
    assert referenced_stat.exists()
    assert not orphan_stat.exists()
    assert not corrupt_stat.exists()


PREPARE_LOOP = """
    import json, os, random, signal, sys, time, traceback
    from pathlib import Path
    from artisan.execution.environments.cache_entries import discard_entry, use_entry
    from artisan.execution.environments.preparation_lock import preparation_lock

    root, deadline = Path(sys.argv[1]), time.time() + float(sys.argv[2])

    def prepare(entry, marker, record):
        with preparation_lock(entry):
            use_entry(entry)
            if not (entry / marker).exists():
                if entry.exists():
                    discard_entry(entry)
                entry.mkdir()
                (entry / "payload").write_text(entry.name)
                if random.random() < 0.1:
                    os.kill(os.getpid(), signal.SIGKILL)
                (entry / marker).write_text(record)

    def prepare_and_use(digit):
        dependencies = root / "deps" / (str(digit % 2) * 64)
        target = root / "targets" / (str(digit) * 64)
        prepare(dependencies, ".artisan-dependencies.json", "{}")
        record = json.dumps({"workspace": str(dependencies)})
        prepare(target, ".artisan-native.json", record)
        for _ in range(10):
            for entry in (dependencies, target):
                assert (entry / "payload").read_text() == entry.name
            time.sleep(0.0005)

    uses = 0
    while time.time() < deadline:
        child = os.fork()
        if child == 0:
            random.seed()
            try:
                prepare_and_use(random.randrange(4))
            except BaseException:
                traceback.print_exc()
                os._exit(1)
            os._exit(0)
        status = os.waitstatus_to_exitcode(os.waitpid(child, 0)[1])
        assert status in (0, -signal.SIGKILL), status
        uses += status == 0
    print(uses)
"""

PRUNE_LOOP = """
    import sys, time
    from datetime import timedelta
    from pathlib import Path
    from artisan.execution.environments.cache_cleanup import prune_environments

    root, deadline = Path(sys.argv[1]), time.time() + float(sys.argv[2])
    removed = 0
    while time.time() < deadline:
        result = prune_environments(root, older_than=timedelta(0))
        assert result.failures == (), result.failures
        removed += len(result.removed)
    print(removed)
"""


def test_entries_never_disappear_while_processes_use_them(root: Path) -> None:
    seconds = 3
    preparers = [_python(PREPARE_LOOP, root, seconds) for _ in range(4)]
    pruners = [_python(PRUNE_LOOP, root, seconds) for _ in range(2)]
    counts = [process.communicate(timeout=60)[0] for process in preparers + pruners]

    assert [process.returncode for process in preparers + pruners] == [0] * 6
    assert sum(map(int, counts[:4])) > 50
    assert sum(map(int, counts[4:])) > 50
    for record in root.glob(f"targets/*/{NATIVE_BINDING_FILENAME}"):
        if record.stat().st_size:
            assert Path(json.loads(record.read_text())["workspace"]).is_dir()
