# Contributor Tasks

Run `pixi task list` to list the tasks available in your checkout. Use
`pixi run -e ENV TASK` to run one in a named environment. The
[project manifest](https://github.com/dexterity-systems/artisan/blob/main/pyproject.toml)
defines the commands.

## Default environment

| Task | Purpose |
|------|---------|
| `setup` | Prepare Graphviz in the selected environment; safe to repeat |
| `install-kernel` | Register the selected environment as the user Artisan kernel |

(dev-environment)=
## Dev environment

| Task | Purpose and resource needs |
|------|----------------------------|
| `install-hooks` | Install this repository's Git hooks |
| `test` | Run unit, integration, S3, and local tutorials together in one worker pool; requires local Docker; S3 uses MinIO or a configured endpoint |
| `test-unit` | Unit tests with automatic workers capped at 16; no external services |
| `test-integration` | End-to-end local pipelines and container checks; requires local Docker |
| `test-docker` | Container cancellation and working-directory checks; requires local Docker |
| `prepare-docker-tests` | Check the selected Docker engine and prepare or reuse the pinned test image |
| `test-s3` | S3 tests; needs Docker/MinIO or `ARTISAN_S3_ENDPOINT` |
| `test-notebook` | CI-runnable tutorial notebooks; excludes Modal notebooks |
| `test-notebook-modal` | Optional Modal tutorials; requires a locked worker project, Modal credentials, and writable S3-compatible storage |
| `test-seq` | Sequential tests for debugging; requires local Docker, excludes notebooks and Modal, and runs S3 tests when storage is available |
| `test-modal` | Optional live Modal tests; needs cloud credentials and each test's prerequisites |
| `fmt` | Format and lint the codebase |
| `build-dist` | Build distribution packages |
| `check-dist` | Validate distribution packages |
| `upload-testpypi` | Publish built distributions to Test PyPI |
| `upload-pypi` | Publish built distributions to PyPI |

The `test` task runs all four local suites together in one worker pool. It keeps
each notebook's cells together and schedules Python tests individually. Notebook
kernels use the active Pixi environment. The individual suite tasks remain
available for focused checks.

The `test`, `test-unit`, `test-integration`, `test-s3`, and `test-notebook` tasks
use the detected physical CPU count up to 16 workers. They set
`POLARS_MAX_THREADS=4`, `OMP_NUM_THREADS=1`, and `OPENBLAS_NUM_THREADS=1` to limit
native-library threads per process.

Override the worker count with `pixi run -e dev test -n 8`, or use an individual
suite command such as `pixi run -e dev test-unit -n 8`.
Use `pixi run -e dev test-unit -n 0` for sequential debugging; add a path or `-k`
to focus the selection. An explicit `-n` still respects the cap; pass
`--maxprocesses` to change that cap. More workers can compete for CPU, memory,
and storage, so measure on your host before increasing concurrency.

CPU detection can report the host's count inside a restricted container or
scheduled allocation. Set an explicit worker count to match the allocated CPUs
there. Modal tasks retain their separate worker settings.

To use an already-running local MinIO service for S3 checks:

```bash
ARTISAN_S3_ENDPOINT=http://127.0.0.1:9000 pixi run -e dev test-s3
```

The tests create and remove isolated buckets. Set `ARTISAN_S3_ACCESS_KEY` and
`ARTISAN_S3_SECRET_KEY` if the service uses credentials other than `minioadmin`.
The `test` and `test-s3` tasks require S3 checks to run: unavailable storage is
an error. Without an explicit endpoint, tests start an isolated container from
the immutable MinIO image pinned in `tests/conftest.py`. This is a third-party
build of the upstream MinIO source from [coollabsio/minio](https://github.com/coollabsio/minio).
Ad hoc `pytest` runs can still skip when storage is unavailable; add
`--require-s3` when every selected S3 test must execute.

The `test`, `test-integration`, `test-docker`, and `test-seq` tasks require a
reachable local Linux Docker engine, including Docker Desktop on macOS. The
full `test` task checks Docker before collecting tests. Start Docker or select
a working local context if setup reports an unavailable socket or access denied.
The selected context is preserved; `DOCKER_CONTEXT` takes precedence over
`DOCKER_HOST`.

Setup automatically builds a small image from the pinned Alpine digest and
reuses it on later runs. The first build needs registry access. An optional
`ARTISAN_DOCKER_CWD_TEST_IMAGE` override selects an existing local Linux image
with `sh` and a declared `WORKDIR`; an invalid override fails setup. Image build
or pull failures are errors, not skips. No manual image export is needed for the
default tasks.

Ad hoc `pytest` runs prepare Docker only when a Docker test executes and may
skip if the engine is unavailable. Add `--require-docker` to fail before
collection instead. `--collect-only` never prepares Docker. For saved release
evidence, follow the
[container qualification](coding-conventions.md#qualify-docker-commands).

## Docs environment

| Task | Purpose |
|------|---------|
| `docs-build` | Build the documentation site |
| `docs-clean` | Remove built documentation |
| `docs-serve` | Serve built docs locally on port 8000 |
