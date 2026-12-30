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

## Threat Model and Non-Goals

Artisan assumes a trusted user and a capable coding agent running on their own
workstation, HPC allocation, or cloud account. Keep complexity proportional to
real scientific and operational failures:

- **Guard against real failures, not tampering:** Defend against accidental
  scientific bugs (contract mismatches, misaligned batches, scrambled lineage,
  stale cache reuse), process crashes, OOMs, orphaned child/GPU processes, and
  accidental credential leaks in persisted records. Do not add tamper-proofing
  or zero-trust defenses against hostile local disks, mutating host binaries
  (`/bin/sh`, `/usr/bin/env`, `libc.a`, system shared libraries), or adversarial
  prompt-injection bots.
- **No speculative hardening:** Do not add verification passes, sidecar proofs,
  or recovery state machines for hypothetical failure modes that have not
  occurred in practice. When an existing rule causes friction, simplify the rule
  instead of layering a workaround or placeholder mechanism on top of it.
- **Standard tooling over bespoke infrastructure:** Use Pixi, PEP 517
  packaging, Docker, Apptainer, Modal, Delta Lake, and Polars through their
  documented public interfaces. Do not introduce bundled C compilers or witness
  binaries, custom binary/ELF parsers, private third-party SDK internals, or
  single-patch version pins unless an upstream bug genuinely blocks core
  functionality with no documented workaround.
- **Design for capable coding agents:** Coding agents using Artisan have Python,
  Polars, and shell access and handle ambiguity well. Prefer direct Python and
  Polars readers, an ergonomic CLI (`--json`), clear Python/Pydantic exceptions,
  and concise Markdown skills over fixed RPC envelopes, custom byte-budget
  pagination, error-stripping boundaries, or bespoke analysis DSLs.
- **Do not imitate legacy overhead:** Existing tamper-proofing, host
  attestation, or bounded-RPC machinery still in the repository is legacy
  complexity, not a pattern to copy or extend. Keep new changes narrow and
  simplify unnecessary checks when touching those areas.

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
~/.pixi/bin/pixi run --locked -e dev test-large-deposit
~/.pixi/bin/pixi run --locked -e dev prepare-docker-tests
~/.pixi/bin/pixi run --locked -e dev test-docker
~/.pixi/bin/pixi run --locked -e dev test-notebook
~/.pixi/bin/pixi run --locked -e dev test-notebook-modal
~/.pixi/bin/pixi run --locked -e dev test-modal
~/.pixi/bin/pixi run --locked -e dev test-modal-seq
~/.pixi/bin/pixi run --locked -e dev test-seq
~/.pixi/bin/pixi run --locked -e dev fmt
~/.pixi/bin/pixi run --locked -e dev pre-commit run --all-files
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
  - `@pytest.mark.integration` — end-to-end pipeline tests using local filesystem storage (live in `tests/integration/`)
  - `@pytest.mark.docker` — needs a local Linux Docker engine (auto-applied to `docker_image` users by `tests/conftest.py`)
  - `@pytest.mark.large_deposit` — over-1-GiB deposit RSS qualification on supported Linux platforms
  - `@pytest.mark.notebook` — executes a tutorial notebook end-to-end via `nbval` (auto-applied by `docs/tutorials/conftest.py`)
  - `@pytest.mark.modal` — ships work to real Modal cloud; needs `MODAL_TOKEN_ID`/`MODAL_TOKEN_SECRET` (also auto-applied to Modal tutorial notebooks)
- Integration tests run in parallel via pytest-xdist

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
2. `~/.pixi/bin/pixi run --locked -e dev pre-commit run --all-files`
3. `~/.pixi/bin/pixi run --locked -e dev test-unit`
4. `~/.pixi/bin/pixi run --locked -e dev test-integration`
5. `~/.pixi/bin/pixi run --locked -e dev test-notebook`
6. `~/.pixi/bin/pixi run --locked -e docs docs-build`

---

## Architecture

```
src/artisan/                # Framework (domain-agnostic)
├── composites/             # Composite operations (reusable op compositions)
│   └── base/               # CompositeDefinition, composition context, called operations, compiled plans
├── execution/              # Worker execution
│   ├── compute/            # Native Python and prepared command execution
│   ├── context/            # Sandbox setup
│   ├── environments/       # Captured Pixi sources, prepared workers, native/OCI/SIF tool targets
│   ├── inputs/             # Input grouping, lineage matching, materialization
│   ├── lineage/            # Explicit lineage validation, resolution, enrichment
│   ├── recording/          # Delivery diagnostics, command evidence, replay configuration
│   ├── transport/          # Transport log constants
│   ├── admitted_worker.py  # Admitted worker entrypoint (with local_worker.py, local_packing.py)
│   ├── assignment.py       # Admitted worker assignment execution and result sealing
│   ├── callback_router.py  # Parent-worker Unix-socket callback IPC (with callback_client.py, _isolated_callback_worker.py)
│   ├── composition.py      # Execute compiled child calls and project retained outputs
│   ├── external_access.py  # Prepared read-only external artifact access bindings
│   ├── curator_unit.py     # Run a curator as one unit with a read-only view of the store
│   ├── invocation.py       # One operation's preprocess/execute/postprocess lifecycle
│   ├── executor.py         # Local definition execution and scratch ownership
│   ├── exceptions.py       # Execution-phase exceptions
│   └── utils.py            # Execution helpers (run-id generation, artifact finalization)
├── inspection/             # Bounded evidence queries, operating guides, and report exports
├── modal/                  # Optional Modal runner and worker runtime (runner.py, _cls_workers.py, unit_owner.py, unit_worker.py, image_store.py, preparation.py, callbacks.py, gpu_types.py, _polling.py)
├── operations/             # Base class + framework ops
│   ├── base/               # OperationDefinition base class
│   ├── curator/            # Curator ops (ConsolidateAppendables, DeclareLineage, Filter, Ingest*, Merge)
│   ├── examples/           # Example/demo operations (DataGenerator, DataTransformer, MetricCalculator)
│   └── lineage.py          # Public lineage-matching helpers for operations
├── orchestration/          # Pipeline engine, dispatch, step execution
│   ├── engine/             # Input capture, source selection, result publication and recovery
│   ├── runners/            # Local worker preparation, launch, packing and cancellation
│   ├── pipeline_manager.py # PipelineManager orchestration entry point
│   ├── _step_queue.py      # Serial step scheduling and predecessor waits
│   ├── _unit_step.py       # Unit admission, dispatch and acceptance for every step
│   ├── runner_api.py       # Stable API for external runner providers
│   ├── replay.py           # Single-execution diagnostic replay
│   ├── run_history.py      # Run-history aggregation reader
│   ├── run_status.py       # Current run and step status readers
│   └── step_future.py      # Step future handle
├── provenance/             # Domain-agnostic provenance traversal (Polars BFS)
├── registry/               # Operation discovery and registration
├── schemas/                # All data models
│   ├── artifact/           # Artifact base, registry, types, array (ArrayArtifact, ArrayAxis), appendable, csv, execution_config, file_ref, metric, external descriptors
│   ├── composites/         # Composition references, execution recipes and wiring
│   ├── execution/          # Admission, assignment, batch strategy, callback wire, called operations, command record, gpu, prepared environment, results, storage config, worker ownership
│   ├── operation_config/   # Command/resource/environment configuration schemas
│   ├── orchestration/      # Pipeline/step config + result schemas
│   ├── provenance/         # Provenance edge + lineage-mapping schemas
│   ├── specs/              # Input/output spec schemas
│   └── enums.py            # Framework enums (CachePolicy, FailurePolicy, GroupByStrategy, TablePath)
├── storage/                # Artifact storage and persistence
│   ├── cache/              # Cache lookup
│   ├── core/               # Artifact store, provenance store, fixed store view, table schemas
│   ├── io/                 # Sealed deliveries, selected terminal plans, verification + repair
│   ├── external_access.py  # External artifact descriptor and mount verification
│   └── publication.py      # Portable read-only publication store export
├── utils/                  # Hashing, paths, filenames, external tools, dotenv, logging
├── visualization/          # Provenance graphs and analytics
│   ├── graph/              # Micro/macro provenance rendering (Graphviz) + interactive stepper
│   ├── inspect.py          # Pipeline/step/metric/CSV/array/command/failure/worker-log readers (inspect_arrays, inspect_commands, inspect_worker_log, ...)
│   ├── outcomes.py         # Metric observation and outcome assessment readers
│   ├── comparison.py       # Run comparison readers
│   └── timing.py           # Timing analytics
├── cli.py                  # Operation commands, inspection, guide, evidence export (_inspection_cli.py), replay + store repair, environment cleanup
└── errors.py               # ArtisanError base + domain exception hierarchy

src/artisan_mcp/            # Optional read-only MCP server (dexterity-artisan[mcp])
├── cli.py                  # `artisan-mcp` CLI entry point
├── config.py               # Server configuration (--delta-root, --load-module)
├── server.py               # FastMCP server assembly
├── prompts.py              # MCP prompts
├── resources/              # Read-only catalog, lineage, and run resources
└── tools/                  # Read-only artifact, catalog, log, outcome, provenance, and run tools
```

`artisan.modal` contains the Modal runner. Install the `modal` extra for its
runtime dependencies. Slurm integration lives in the `artisan-submitit` provider.
Providers implement the contract in `orchestration/runner_api.py`. Operation
dependencies remain declared independently of provider placement.

---

## Documentation

```
docs/
├── getting-started/             # Installation, Pixi, orientation, coding agents
├── tutorials/                   # Interactive notebooks (Diataxis)
│   ├── 01-getting-started/      # First pipeline, exploring results
│   ├── 02-pipeline-design/      # Sources, branching, filtering, multi-input, diamonds, composites
│   ├── 03-caching/              # Resume, cache lookup, force re-run
│   ├── 04-batching/             # Two-level batching, per-artifact dispatch
│   ├── 05-errors-and-control/   # Step overrides, error visibility, pipeline cancellation
│   ├── 06-storage/              # Layout, logging, external files
│   ├── 07-compute-backends/     # Compute routing, Modal
│   ├── 08-analysis/             # Provenance graphs, lineage tracing, timing
│   └── 09-writing-operations/   # Writing operations and composites
├── concepts/                    # Architecture, design principles, provenance, execution flow
├── how-to-guides/               # Writing operations, configuring execution, provenance
├── reference/                   # Positioning, Python API, glossary, comparison to alternatives
└── contributing/                # Contributor tasks, writing docs, coding conventions, tooling decisions
```

---

## Pre-PR Checklist

- [ ] Code: no debug prints, no commented-out code
- [ ] Scope: stays within [Threat Model and Non-Goals](#threat-model-and-non-goals) (no speculative hardening, tamper-proofing, or bespoke wrappers)
- [ ] Tests pass (`~/.pixi/bin/pixi run --locked -e dev test`), new code has tests
- [ ] Formatted and linted (`~/.pixi/bin/pixi run --locked -e dev fmt`)
- [ ] Pre-commit checks pass (`~/.pixi/bin/pixi run --locked -e dev pre-commit run --all-files`)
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
