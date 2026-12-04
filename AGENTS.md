# AGENTS.md

Project conventions for contributors (human and AI).

## Committed content

Committed code, tests, documentation, and generated artifacts must make sense
from a fresh checkout and references available to the repository's intended
audience. Do not cite private or uncommitted planning documents by path,
title, identifier, or section number. State the relevant behavior, constraint,
or rationale directly, or reference documentation available to that audience.

Use portable paths and synthetic example identities, and omit incidental
personal or organizational metadata. Preserve required attribution, copyright
and license notices, intentionally published project metadata, and the meaning
and validation of evidence. Do not rewrite immutable evidence or weaken
identity checks to satisfy this rule.

---

## Environment

| Setting     | Value                       |
| ----------- | --------------------------- |
| Environment | Pixi 0.83.0 (`~/.pixi/bin/pixi`) |
| Formatting  | Ruff                        |
| Testing     | Pytest                      |
| Docs        | Jupyter Book 2 (MyST)       |

IMPORTANT: Always use the full pixi path (`~/.pixi/bin/pixi`) when running
commands. The short `pixi` form is for user-facing docs only.

### Pixi lock discipline

Use ordinary `pixi run` and `pixi install` for local development. Keep `--locked`
in CI and for agent tasks unrelated to environment changes, so those commands
stop instead of incidentally rewriting `pixi.lock`.

After dependency, Python requirement, or platform edits, refresh the lock with
`~/.pixi/bin/pixi lock`, review the diff, and commit the manifest and lockfile
changes together. Comments and task-only edits do not require relocking.
Keep the committed lockfile and the static `[project].version`; ordinary feature
work does not bump the version. After a version change, `pixi install` or
`pixi run` synchronizes the installed metadata, including in locked mode.
A version-only edit does not require a lockfile update.

If `pixi.lock` becomes dirty unexpectedly, inspect the diff and its cause.
Restore only changes confirmed to be incidental to the task, preserving any
existing user changes and lock updates required by manifest edits.

### Worktree environments

Run Pixi from the assigned worktree and let it install that checkout's own
`.pixi/envs/` environments. Do not copy, symlink, or activate another worktree's
installed environment. Pixi's shared package cache can remain shared. When
checking isolation, verify that `sys.executable` and `artisan.__file__` both
point into the assigned checkout.

---

## Commands

These agent commands retain `--locked` to prevent incidental lockfile changes.
Local development examples in the README and docs use ordinary Pixi commands.

```bash
~/.pixi/bin/pixi install --locked
~/.pixi/bin/pixi run --locked -e dev test
~/.pixi/bin/pixi run --locked -e dev test-unit
~/.pixi/bin/pixi run --locked -e dev test-integration
~/.pixi/bin/pixi run --locked -e dev test-s3
~/.pixi/bin/pixi run --locked -e dev test-notebook
~/.pixi/bin/pixi run --locked -e dev test-notebook-modal
~/.pixi/bin/pixi run --locked -e dev test-seq
~/.pixi/bin/pixi run --locked -e dev fmt
~/.pixi/bin/pixi run --locked -e docs docs-build
~/.pixi/bin/pixi run --locked python script.py
```

---

## Code Style

Follow the [coding conventions](docs/contributing/coding-conventions.md) when writing, reviewing, or refactoring source code.

- **DRY, YAGNI, KISS** — no premature abstractions
- **No backwards-compat shims** — when removing/renaming, delete completely
- **Fail fast** — validate inputs early, raise clear exceptions
- **Type hints** on all function signatures
- **Comments for "why"**, not "what"
- **Functions < 30 lines** ideally
- **Specific exceptions** — no bare `except:`
- **Google-style docstrings:**

```python
def example(param1: str, param2: int = 0) -> bool:
    """Short description.

    Args:
        param1: Description.
        param2: Description. Defaults to 0.

    Returns:
        Description.

    Raises:
        ValueError: When param1 is empty.
    """
```

---

## Testing

Tests mirror source structure: `tests/artisan/{module}/`

- Files: `test_<module>.py`
- Functions: `test_<function>_<scenario>`
- Cover: happy path, edge cases, error conditions
- Markers separate test type from resource needs:
  - `@pytest.mark.integration` — end-to-end pipeline tests (live in `tests/integration/`)
  - `@pytest.mark.s3` — needs MinIO/S3 (auto-applied to `s3_fs` users; `[local, s3]` backend params mark the s3 param explicitly)
- Integration and s3 tests run in parallel via pytest-xdist

---

## Git Conventions

### Branch Naming

```
feat/[name]      fix/[name]       refactor/[name]
docs/[name]      test/[name]      chore/[name]
```

### Commit Format

```
type: Brief description

```

Types: `feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `perf`, `style`

### PR Validation Order

1. `~/.pixi/bin/pixi run --locked -e dev fmt`
2. `~/.pixi/bin/pixi run --locked -e dev test-unit`
3. `~/.pixi/bin/pixi run --locked -e dev test-integration`
4. `~/.pixi/bin/pixi run --locked -e dev test-s3`
5. `~/.pixi/bin/pixi run --locked -e dev test-notebook`
6. `~/.pixi/bin/pixi run --locked -e docs docs-build`

---

## Architecture

```
src/artisan/                # Framework (domain-agnostic)
├── composites/             # Composite operations (reusable op compositions)
│   └── base/               # CompositeDefinition, composition context, compiled plans
├── execution/              # Worker execution
│   ├── compute/            # Native Python and prepared command execution
│   ├── context/            # Execution context builder + sandbox setup
│   ├── environments/       # Captured Pixi sources, prepared workers, OCI/SIF tool targets
│   ├── executors/          # Curator execution and streamed result staging
│   ├── inputs/             # Input grouping, instantiation, lineage matching, materialization
│   ├── lineage/            # Explicit lineage validation, resolution, enrichment
│   ├── models/             # Execution unit model
│   ├── recording/          # Execution records, command evidence, replay snapshots + parquet writer
│   ├── transport/          # Transport log constants
│   ├── assignment.py       # Admitted worker assignment execution and result sealing
│   ├── composition.py      # Execute compiled child calls and project retained outputs
│   ├── invocation.py       # One operation's preprocess/execute/postprocess lifecycle
│   ├── executor.py         # Local definition execution and scratch ownership
│   ├── exceptions.py       # Execution-phase exceptions
│   └── utils.py            # Execution helpers (run-id generation, artifact finalization)
├── modal/                  # Optional Modal runner and worker runtime
├── inspection/             # Bounded evidence queries, operating guides, and report exports
├── operations/             # Base class + framework ops
│   ├── base/               # OperationDefinition base class
│   ├── curator/            # Curator ops (Filter, Merge, Ingest*, DeclareLineage)
│   └── examples/           # Example/demo operations (DataGenerator, DataTransformer, MetricCalculator)
├── orchestration/          # Pipeline engine, dispatch, step execution
│   ├── engine/             # Input capture, source selection, result publication and recovery
│   ├── runners/            # Local worker preparation, launch, packing and cancellation
│   ├── pipeline_manager.py # PipelineManager orchestration entry point
│   ├── _step_queue.py      # Serial step scheduling and predecessor waits
│   ├── _creator_step.py    # Creator and composite unit admission, dispatch and acceptance
│   ├── _curator_step.py    # Store-bound curator execution and settlement
│   ├── runner_api.py       # Stable API for external runner providers
│   ├── replay.py           # Single-execution diagnostic replay
│   ├── run_history.py      # Run-history aggregation reader
│   ├── run_status.py       # Current run and step status readers
│   └── step_future.py      # Step future handle
├── provenance/             # Domain-agnostic provenance traversal (Polars BFS)
├── registry/               # Operation discovery and registration
├── schemas/                # All data models
│   ├── artifact/           # Artifact base, registry, types, metric, file_ref, csv, execution_config
│   ├── composites/         # Composition references, execution recipes and wiring
│   ├── execution/          # Execution context, record, results, worker config, storage config
│   ├── operation_config/   # Command/resource/environment configuration schemas
│   ├── orchestration/      # Pipeline/step config + result schemas
│   ├── provenance/         # Provenance edge + lineage-mapping schemas
│   ├── specs/              # Input/output spec schemas
│   └── enums.py            # Framework enums (CachePolicy, FailurePolicy, GroupByStrategy, TablePath)
├── storage/                # Artifact storage and persistence
│   ├── cache/              # Cache lookup
│   ├── core/               # Artifact store, provenance store, table schemas
│   └── io/                 # Sealed deliveries, selected terminal plans, verification + repair
├── utils/                  # Hashing, paths, filenames, external tools, dotenv, logging
├── visualization/          # Provenance graphs and analytics
│   ├── graph/              # Micro/macro provenance rendering (Graphviz) + interactive stepper
│   ├── inspect.py          # Pipeline/step/metric/CSV/failure inspection readers
│   └── timing.py           # Timing analytics
├── cli.py                  # Operation commands, inspection, replay + store repair
└── errors.py               # ArtisanError base + domain exception hierarchy
```

`artisan.modal` contains the Modal runner. Install the `modal` extra for its
runtime dependencies. Slurm integration lives in the `artisan-submitit` provider.
Providers implement the contract in `orchestration/runner_api.py`. Operation
dependencies remain declared independently of provider placement.

---

## Documentation

```
docs/
├── getting-started/             # Installation, first pipeline, core concepts
├── tutorials/                   # Interactive notebooks (Diataxis)
│   ├── 01-getting-started/      # First pipeline, exploring results
│   ├── 02-pipeline-design/      # Sources, branching, filtering, multi-input, diamonds, composites
│   ├── 03-caching/              # Resume, cache lookup, force re-run
│   ├── 04-batching/             # Two-level batching, per-artifact dispatch
│   ├── 05-errors-and-control/   # Step overrides, error visibility, pipeline cancellation
│   ├── 06-storage/              # Layout, logging, external files
│   ├── 07-compute-backends/     # Compute routing, external runners, Modal
│   ├── 08-analysis/             # Provenance graphs, lineage tracing, timing
│   └── 09-writing-operations/   # Writing operations and composites
├── concepts/                    # Architecture, design principles, provenance, execution flow
├── how-to-guides/               # Writing operations, configuring execution, provenance
├── reference/                   # Positioning, Python API, glossary, comparison to alternatives
└── contributing/                # Writing docs, coding conventions, tooling decisions
```

---

## Pre-PR Checklist

- [ ] Code: no debug prints, no commented-out code
- [ ] Tests pass (`~/.pixi/bin/pixi run --locked -e dev test`), new code has tests
- [ ] Formatted and linted (`~/.pixi/bin/pixi run --locked -e dev fmt`)
- [ ] Docs build (`~/.pixi/bin/pixi run --locked -e docs docs-build`)
- [ ] Commits are atomic with proper messages
- [ ] Self-reviewed all changes

---

## Personal Overrides

Use your coding agent's personal settings or local instruction mechanism for
individual preferences, and keep local files gitignored. Shared project
conventions belong in this file. See
[personal instructions](docs/getting-started/using-coding-agents.md#personal-instructions)
for details.
