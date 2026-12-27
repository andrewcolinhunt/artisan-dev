# Artisan

A Python framework for building reusable computational abstractions and
queryable result records that people and coding agents can extend.

Artisan helps researchers and coding agents define the data types and tool
integrations a field works with once, instead of rewriting wrappers, parsers,
and glue scripts for every study. It checks how tools exchange data, handles
their execution across local or remote compute, and records how individual
results were produced.

The goal is for each investigation to contribute methods and evidence that
later work can build on. Tested integrations, composed methods, and
inspectable results remain available to another researcher or agent without
reconstructing the original run.

Artisan grew out of computational protein design. Other fields can use the
same framework with their own tools and data types.

---

## What Artisan provides

### Define shared concepts and reusable tools

A package for a field gives its tools a shared vocabulary. In protein design,
this includes structures, sequences, annotations, measurements, and named
methods. Tool authors handle input preparation, execution, and output
interpretation inside reusable integrations, with tool dependencies declared
independently in locked Pixi projects.

Each integration specifies the inputs it accepts, its parameters, the outputs
it produces, and how outputs derive from inputs. Artisan validates those
contracts when modules are imported. Tests and fixes stay with the
integration, so improvements apply everywhere the tool is used.

### Run directly or scale with full tracking

Artisan separates running a tool from persisting a pipeline step, so one
integration works at different levels of overhead:

- **Direct execution in Python:** Call a wrapped tool or composition directly
  from a script, notebook, or fast agent loop without opening a store or
  paying commit overhead.
- **Bounded composition:** Group multi-step methods or adaptive loops under
  one worker, cache, and persistence boundary while keeping temporary
  intermediates out of storage.
- **Tracked pipelines:** Run work through the pipeline manager when you need
  durable storage, batching, crash recovery, qualified result caching, and
  exact provenance across steps.

The same integrations run locally with worker processes, on Modal with the
bundled runner, or on Slurm through the separate `artisan-submitit` provider.

### Use accumulated history in new computations

Artisan preserves a queryable history of persisted computational work. It
connects each execution to its inputs, parameters, software, and outputs, and
each individual result to the specific inputs it was derived from. These
relationships remain explicit even when a tool processes many inputs in a
batch.

Later steps and new analyses can use that history to compare methods, evaluate
related results, revisit earlier inputs, and decide what to compute next. For
example, you can compare protein designs from previous experiments, trace
promising scores back to their original designs and settings, and select them
for further evaluation. Cached results are reused automatically when qualified
software, declared inputs, and settings match a previous computation. Reuse
needs a
[prepared environment](docs/how-to-guides/execute-environments.md); each step
[says why it ran again](docs/how-to-guides/configuring-execution.md#see-why-a-step-ran-again).

### Build lasting abstractions with coding agents

Without explicit contracts, coding agents tend to generate one-off scripts and
reinvent file parsers for each task. Artisan gives agents checked interfaces
and portable skills so they can author reusable data types, tool integrations,
and pipelines that stay tested in a codebase.

For persisted runs, structured inspection interfaces let people and agents
query run status, failures, accepted outputs, and lineage directly, without
scraping logs or reconstructing directory layouts.

See [Positioning and Design Approach](docs/reference/positioning.md) for the
design tradeoffs and current limits, and the
[orientation](docs/getting-started/orientation.md) for the execution and
storage model.

> **Status:** This project is in early development. APIs may change between
> releases.

---

## Quick start

**Prerequisites:** [Pixi 0.83.0](https://pixi.sh) and either Linux (x86_64 or
aarch64) or Apple Silicon macOS for this native Python pipeline. Pixi supplies
Python 3.12 and the other dependencies.

```bash
# Install Pixi (if needed)
curl -fsSL https://pixi.sh/install.sh | PIXI_VERSION=v0.83.0 bash
# Restart your terminal if Pixi was newly installed.

# Clone and install
git clone https://github.com/dexterity-systems/artisan.git
cd artisan

pixi install
pixi run setup

# Verify
pixi run python -c "import artisan; print('Artisan installed successfully')"
```

→ **[Installation](docs/getting-started/installation.md)** for Graphviz verification
and notebook setup; **[Getting Started guide](docs/getting-started/index.md)** for
your first pipeline and the mental model behind the framework.

---

## Quick example

This pipeline reuses the built-in example operations to generate datasets,
transform them, and compute metrics. `Filter` uses the scores from the selected
step and keeps three of the five datasets.

```python
from pathlib import Path

from artisan.orchestration import PipelineManager
from artisan.operations.examples import DataGenerator, DataTransformer, MetricCalculator
from artisan.operations.curator import Filter
from artisan.visualization import inspect_step

run_root = Path("runs").resolve()
pipeline = PipelineManager.create(
    name="my_pipeline",
    delta_root=str(run_root / "delta"),
    staging_root=str(run_root / "staging"),
    working_root=str(run_root / "working"),
)

generated = pipeline.run(
    DataGenerator, name="generate", params={"count": 5, "seed": 42}
)
transformed = pipeline.run(
    DataTransformer,
    name="transform",
    inputs={"dataset": generated.output("datasets")},
    params={"scale_factor": 2.0, "noise_amplitude": 0.0},
)
scored = pipeline.run(
    MetricCalculator,
    name="score",
    inputs={"dataset": transformed.output("dataset")},
)
filtered = pipeline.run(
    Filter,
    name="filter",
    inputs={"passthrough": transformed.output("dataset")},
    params={
        "criteria": [
            {
                "metric": "distribution.median",
                "operator": "gt",
                "value": 1.0,
                "step_number": scored.step_number,
            },
        ]
    },
)

assert pipeline.finalize()["overall_success"]
selected = inspect_step(
    str(run_root / "delta"),
    filtered.step_number,
    pipeline_run_id=pipeline.config.pipeline_run_id,
)
assert selected.height == 3
```

## Development setup

### Environments

Pixi manages three environments, all sharing a single dependency solve:

| Environment | Activate with | Purpose |
| ----------- | ------------- | ------- |
| `default` | `pixi run …` | Core runtime — everything needed to run pipelines |
| `dev` | `pixi run -e dev …` | Testing, linting, formatting, notebooks, read-only MCP server |
| `docs` | `pixi run -e docs …` | Documentation building (Jupyter Book 2) |

Prepare the dev environment and explicitly install the repository's Git hooks:

```bash
pixi install -e dev
pixi run -e dev setup
pixi run -e dev install-hooks
```

`setup` prepares Graphviz in the selected environment. To use that environment
in notebooks, run `pixi run -e dev install-kernel` separately. Kernel
registration sets the **Artisan** kernel to the environment that ran the task.

### Pixi lockfile workflow

Use ordinary `pixi install` and `pixi run` for local development. CI and agent
tasks unrelated to environment changes use `--locked` to prevent incidental
lockfile updates. Review required lockfile changes alongside dependency or
platform edits and commit them together. Comments and task-only edits do not
require relocking. See
[reviewing lockfile changes](docs/getting-started/using-pixi.md#reviewing-lockfile-changes)
for the refresh and review workflow.

Each Git worktree uses its own Pixi environments. For setup and verification,
see [working in multiple worktrees](CONTRIBUTING.md#working-in-multiple-worktrees).

### Running tests

```bash
pixi run -e dev test
pixi run -e dev test-unit
```

`test` runs unit, integration (including `large_deposit` RSS qualification on
Linux), container, and local notebook tests; it requires local Docker. Modal
checks are separate. See the
[development task list](docs/contributing/contributor-tasks.md#dev-environment)
for focused suites and their resource requirements.

### Formatting and linting

```bash
pixi run -e dev fmt
```

### Shell completions

Enable tab-completion for `pixi` commands and tasks:

```bash
# Bash — add to ~/.bashrc
echo 'eval "$(pixi completion --shell bash)"' >> ~/.bashrc

# Zsh — add to ~/.zshrc
echo 'eval "$(pixi completion --shell zsh)"' >> ~/.zshrc
```

Restart your shell or `source` the file to activate.

---

## Documentation

See the [changelog](CHANGELOG.md) for release changes and upgrade requirements.

```bash
pixi run -e docs docs-build
pixi run -e docs docs-serve
pixi run -e docs docs-clean
```

- **[Getting Started](docs/getting-started/index.md)** — Installation and first
  steps
- **[Tutorials](docs/tutorials/index.md)** — Interactive notebooks from first
  steps through advanced patterns
- **[How-to Guides](docs/how-to-guides/index.md)** — Task-oriented guides for
  building pipelines, writing operations, and more
- **[Concepts](docs/concepts/index.md)** — Architecture, design principles, and
  system internals
- **[Reference](docs/reference/index.md)** — Positioning, public API lookup,
  alternatives, and terminology

---

## Coding agent integration

Start your coding agent in the repository and have it read
[AGENTS.md](AGENTS.md) for shared project conventions. Artisan also includes
portable Agent Skills for scaffolding artifact types, operations, composites,
and pipelines, and for inspecting existing runs. The skill packages live under
`skills/`; agents that support `.agents/skills/` discover the same files there.

| Skill | Description |
|-------|-------------|
| `artifact-write` | Scaffold or review a custom artifact model and its registration |
| `operation-write` | Scaffold or review an `OperationDefinition` subclass |
| `composite-write` | Scaffold or review a `CompositeDefinition` subclass |
| `pipeline-write` | Scaffold a pipeline script composing operations |
| `pipeline-operate` | Inspect runs, diagnose failures, trace outputs, and assess or compare available evidence |

For another repository, install complete skill folders, including their
references, through your agent's supported skill installation mechanism.
Claude Code users can also use the repository's plugin distribution. See
[Using Coding Agents](docs/getting-started/using-coding-agents.md) for setup,
example prompts, and personal settings.

`pipeline-operate` uses local Python or CLI inspection when the project's
environment can access the selected store. Base Artisan includes these readers,
offline guidance and request/response schemas. No MCP server is needed:

```bash
pixi run artisan guide show pipeline-operate
pixi run artisan inspect list --json
```

The guidance identifies the executing package version and the exact text being
read. Installing the Python package makes this guidance available; host skill
installation is separate. See [Inspecting Evidence](docs/how-to-guides/inspecting-evidence.md)
for local queries and [Exporting Evidence](docs/how-to-guides/exporting-evidence.md)
for complete saved assessments and comparisons.

For a selected remote connection, [connect an MCP client](docs/how-to-guides/connecting-mcp.md)
to the optional read-only `artisan-mcp` server and use its advertised schemas.
An explicit remote target stays selected even when a local store contains the
same run ID.

---

## Architecture

Artisan is a domain-agnostic computational framework. It handles direct
operation execution, bounded composition, tracked pipeline orchestration,
storage, provenance tracking, and checked input, output, and lineage contracts.
Domain packages extend it with custom artifact types, operations, and
composites.

See [Architecture Overview](docs/concepts/architecture-overview.md) for details.
