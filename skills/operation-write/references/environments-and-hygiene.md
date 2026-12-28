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

1. **First-party adapters and Python wrappers (`{ path = "." }`):** keep a local
   source package under the manifest root satisfying Artisan's static Hatch
   profile (`hatchling` compatible with `1.31.0`, static `project.name` and
   `project.version`, explicit `packages` or `only-include`, no `..` in
   `force-include`, no `/` or `\` in `license-files`, an in-root `.gitignore`
   when a parent has one, and no `[pypi-options] no-build = true`). Artisan
   builds deterministic derived wheels on demand instead of committing prebuilt
   `.whl` files.
2. **Third-party or patched wheels shared across independent operations:** use
   PyPI/conda-forge or publish immutable wheels to a static PEP 503 simple index
   and declare `{ version = "==...", index = "https://<host>/simple/<channel>/" }`.
   Pixi 0.83.0 records and verifies a top-level `sha256:` in `pixi.lock` for
   index-resolved packages (including offline), whereas `#sha256=` fragments on
   `direct+https://` URLs are ignored during lock and install.
3. **Coupled operation families sharing a local wheel:** share one `pixi.toml`
   and `pixi.lock` with named `[environments]` and a sibling wheel directory
   beneath that manifest root. Artisan captures real bytes only for the selected
   environment's wheels and materializes unselected local `.whl` files as 0-byte
   placeholders.

### Sliced hashing and preparation immutability

- `EnvironmentSource` hashes only the selected environment and platform slices
  (`selected_manifest_sha256`, `selected_lock_sha256`) plus narrowed
  `source_membership()` (`pyproject.toml`, configured package scan roots,
  `.gitignore`/`.hgignore`, and Hatch `license-files`).
- Declared `project.readme` files are materialized as empty placeholders for
  local wheel builds, so README edits do not invalidate prepared targets unless
  the file is also packaged into the wheel (`packages`, `only-include`,
  `force-include`, or `license-files`) or listed in
  `[tool.dexterity-artisan.environment] assets`.
- Unselected environments, tasks, platforms, TOML comments, dev/lint/docs tool
  sections, and unrelated repo directories (`docs/`, `tests/`, `scripts/`) do
  not invalidate prepared targets.
- Unselected local directory packages in a shared lockfile must still satisfy
  static Hatch metadata so Pixi's workspace lock validation passes.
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
