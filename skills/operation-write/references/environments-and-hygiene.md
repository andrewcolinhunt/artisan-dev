# Tool Environments and Diagnostic Hygiene

Use this reference alongside `SKILL.md` when declaring `Environment.from_pixi`
software or auditing scientific vs. diagnostic outputs.

## Declaring and packaging command environments

Keep `pixi.toml` and `pixi.lock` beside the operation package and include them
in the distribution:

```python
from pathlib import Path

from artisan.schemas import Environment

environment: Environment = Environment.from_pixi(
    Path(__file__).resolve().with_name("pixi.toml"),
    name="tools",
)
```

- The declaration performs no installation at import time. Multiple operations
  sharing one `Environment` constant reuse a single prepared target.
- Keep all source references confined beneath the manifest root (no `..`
  traversal and no symlinks). Additional non-package files can be declared under
  `[tool.dexterity-artisan.environment]` with `assets = ["relative/path"]`.
- `environment` governs `execute_command()` and the child process launched by
  `run_function_as_command = True`. Native `execute_function()`, `preprocess()`,
  and `postprocess()` always run in the runner's worker environment.
- For `run_function_as_command = True`, both `dexterity-artisan` and the
  operation's package must be installed in the tool environment.

### Three-tier dependency packaging policy

1. **First-party adapters and Python wrappers (`{ path = "." }`):** keep a
   standard PEP 517 local source package (`hatchling`, `setuptools`, `flit`,
   `maturin`, `scikit-build-core`, `uv_build`, etc.) under the manifest root
   with static `project.name` and no `[pypi-options] no-build = true`. Artisan
   builds local wheels on demand with `uv` and hashes their semantic contents
   instead of committing prebuilt `.whl` files.
2. **Third-party or patched wheels shared across independent operations:** use
   PyPI/conda-forge or publish immutable wheels to a static PEP 503 simple index
   and declare `{ version = "==...", index = "https://<host>/simple/<channel>/" }`.
   Pixi records and verifies a top-level `sha256:` in `pixi.lock` for
   index-resolved packages (including offline), whereas `#sha256=` fragments on
   `direct+https://` URLs are ignored during lock and install.
3. **Coupled operation families sharing a local wheel:** share one `pixi.toml`
   and `pixi.lock` with named `[environments]` and a sibling wheel directory
   beneath that manifest root. Artisan captures real bytes only for the selected
   environment's wheels and materializes unselected local `.whl` files as 0-byte
   placeholders.

### Pure-Python overlay packages (`extra_packages`)

When a local package only uses dependencies already locked in a base Pixi
environment, layer it onto that base environment without duplicating `pixi.lock`
or mutating the base `.pixi/envs/` installation:

```python
from pathlib import Path

from artisan.orchestration.runners import LocalRunner
from artisan.schemas import Environment

pkg_dir = Path("/abs/path/to/my_experiment")  # PEP 517 pyproject.toml, no symlinks
worker_env = Environment.from_pixi(
    Path("/abs/path/to/base/pyproject.toml"),
    name="default",
    extra_packages=(pkg_dir,),
)
runner = LocalRunner(environment=worker_env)
runner.prepare(MyOperation)
```

- Any standard PEP 517 build backend works (`hatchling`, `setuptools`,
  `flit_core`, `uv_build`, etc.), with static `[project].name` and
  `[project].version`, no `[project.optional-dependencies]`, and all
  `[project].dependencies` already satisfied by the base `pixi.lock`.
- Bare `LocalRunner()` (non-cacheable) accepts unpackaged `.py` modules and
  namespace packages on `sys.path` or `PYTHONPATH` as long as they do not shadow
  installed distributions or live in `__main__`. Prepared
  `LocalRunner(environment=...)`, `ModalRunner`, and `SlurmRunner` require
  installed packages or `extra_packages`.

### Sliced hashing and preparation immutability

- `EnvironmentSource` hashes only the selected environment and platform slices
  (`selected_manifest_sha256`, `selected_lock_sha256`), declared assets and
  activation scripts, and each local package's canonical semantic wheel digest
  (`wheel_sha256`, skipping `*.pyc`, `RECORD`, volatile `WHEEL` generator
  headers, and `METADATA` long descriptions). Lookup validates local source
  trees via host-local scoped stat snapshots (`package-stat/`) respecting
  PEP 517 package roots and `.gitignore` without rebuilding wheels.
- Editing an unpackaged `project.readme` does not invalidate prepared targets
  or cached steps unless the file is also packaged into the built wheel (for
  example as package data or a license file) or listed in
  `[tool.dexterity-artisan.environment] assets`.
- Unselected environments, tasks, platforms, TOML comments, and dev/lint/docs
  tool sections do not invalidate prepared targets.
- Custom Modal `base_image` overrides must pin an immutable `@sha256:...` digest
  and provide `git` when any locked environment has `git+` PyPI dependencies.
- Prepare missing software explicitly with `runner.prepare(MyOp)` before running.
  Managed command execution currently requires Linux x86_64 for preparation and
  launch; native Python `LocalRunner()` also supports Linux aarch64 and Apple
  Silicon macOS. Missing declared targets fail fast rather than falling back to
  the worker environment.

## Separating scientific outputs from diagnostics

Artisan automatically records operational diagnostics outside scientific tables
under `_artisan/diagnostics/<assignment_id>/<attempt>/<generation>/<delivery_id>/execution.json`:

- Per-phase timings and `duration_seconds`
- `CommandRecording` (requested/wrapped argv, working directory, tool metadata,
  environment variable names, exit codes, and secret redaction)
- Bounded, redacted `tool_output` (`stdout` + `stderr` on both success and
  failure), captured via `ExecuteInput.log_path` (`tool_output.log`)
- `ObservedGPUHost` and `ExecutionResourcesObservation`

Rules for operation authors:

- Let external tools log to `stdout`/`stderr`; never write unrelated files to
  `ExecuteInput.log_path` and never package `native.log`, wall-clock durations,
  memory/GPU telemetry, host/container scratch paths, or duplicate copies of
  inputs/configs as `FileRefArtifact`.
- Reserve `FileRefArtifact` for irreducible scientific payloads consumed
  downstream or required by domain retention policy.
- Keep all scientific artifact bytes and metadata deterministic and portable:
  omit OS usernames, wall-clock timestamps, archive member `mtime`s, scratch
  paths, and resolved mount aliases (never call `Path.resolve()` or
  `os.path.realpath()` on `external_root` or paths derived from it).
- **`PublicationExport` contract:** `export_publication(..., redact=...)`
  (`artisan.storage`) omits `_artisan/diagnostics/` automatically and redacts
  classified operational fields while treating scientific artifacts and
  `FileRefArtifact` carriers as immutable protected evidence. If a redacted
  substring appears inside uncompressed scientific content or metadata, export
  fails with `ValueError`. Compressed archives bypass raw-byte scanning during
  export, so any scientific archive must normalize member order and timestamps
  and exclude operational paths.
