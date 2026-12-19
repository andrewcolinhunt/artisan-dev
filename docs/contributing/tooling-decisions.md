# Tooling Decisions

Artisan uses Pixi for environments, native runners for execution, and Delta Lake
for storage. The sections below explain these and other tool choices; follow
the linked guides for setup.

## Environment management: Pixi

Artisan needs Python packages and system tools, including Graphviz for graphs
and Node.js for the documentation build. Pixi resolves conda and PyPI dependencies
into one lockfile with runtime, development, and documentation environments.

The lockfile records versions for each supported platform. Pixi adds a tool to
install and a lockfile to maintain; see
[reviewing lockfile changes](../getting-started/using-pixi.md#reviewing-lockfile-changes).
See [installation](../getting-started/installation.md) and
[using Pixi](../getting-started/using-pixi.md).

## Packaging: Hatchling

Hatchling builds the wheel and source distribution from the `src` layout.
`[project].version` in `pyproject.toml` supplies one tracked version, which stays
constant across development commits and worktrees. `artisan.__version__` reads
the installed distribution metadata; `pixi install` or `pixi run` synchronizes
it after a version edit. Builds need no Git metadata.

Release preparation updates the tracked version. The publishing workflow checks
the built wheel and source distribution against the release tag
before upload; see [release preparation](https://github.com/dexterity-systems/artisan/blob/main/CONTRIBUTING.md#package-versions-and-releases).

## Orchestration: native runners

`PipelineManager` owns step preparation, sequencing, caching, and persistence.
A lifecycle runner submits work, collects ordered results, and handles
cancellation for a step. Local execution launches owned worker processes and does
not require an orchestration service.

Artisan includes the Modal runner in `artisan.modal`. External providers
implement the same runner contract. Scheduler configuration,
remote job ownership, and provider-specific logs stay in those packages.
The optional `artisan-submitit` provider supplies SLURM execution through
[Submitit](https://github.com/facebookincubator/submitit).

Artisan does not supply a scheduling service or a live orchestration dashboard.
Its persisted state supports inspection of runs and their results. See
[external step-runner providers](coding-conventions.md#external-step-runner-providers)
and [execution flow](../concepts/execution-flow.md).

## Storage: Delta Lake and Polars

Delta Lake stores table data and transaction logs without requiring a database
server. While Delta Lake itself supports both filesystems and object stores,
Artisan currently restricts pipeline stores to local filesystems. Polars
supplies dataframe queries and CSV processing. This suits workloads that already
have local or shared filesystem storage and need to inspect artifacts, metrics,
and provenance together.

Delta transactions are atomic within one table. Artisan adds a completion record
so supported readers expose related changes only after the logical commit
finishes. Raw Delta queries bypass that boundary. These visibility checks do
not audit historical integrity or guarantee low memory use.
See [storage and Delta Lake](../concepts/storage-and-delta-lake.md) for the
visibility guarantees, recovery behavior, and external-file handling.

## Identity: xxHash

Artisan uses `xxh3_128` to hash canonical artifact and execution descriptions.
Its speed is useful when identities are computed frequently. It is a
non-cryptographic hash; content addressing is not an authenticity or security
mechanism.

Stable identity depends on the canonical description being hashed, not on the
hash function alone. See
[artifacts and content addressing](../concepts/artifacts-and-content-addressing.md).

## Validation: Pydantic

Pydantic models describe operation parameters, schemas, and configuration.
They validate input and provide JSON schemas for discovery. Dataclasses are
also used for internal and transport results where those responsibilities are
not needed.

Parameter descriptions are read from schema fields and Google-style docstrings.
This lets operation discovery use descriptions maintained with the code. See
[operation authoring](../how-to-guides/writing-creator-operations.md).

## Quality checks: Ruff, mypy, and pytest

Ruff formats Python and checks lint rules. Mypy checks types. Pre-commit also
runs `check-repo-hygiene` (blocking machine-specific paths, hostnames, Modal
IDs, and committed notebook outputs) along with documentation and metadata
checks. Pytest covers runtime contracts and pipeline integration, with
pytest-xdist for selected parallel suites. Notebook tests execute the tutorial
cells.

Notebook assertions check expected outcomes; execution alone catches only code
failures. The docs build checks rendering. The
[task list](contributor-tasks.md#dev-environment)
and [documentation guide](writing-docs.md#building-and-previewing-docs) describe
how to run the relevant checks.

## Graphs and documentation

Graphviz lays out provenance graphs and renders them as SVG, PNG, or PDF. Both
the Python package and the `dot` executable are needed; Pixi supplies them.

Jupyter Book 2 uses MyST to build Markdown and notebook pages into a static site.
The site keeps workflow explanations separate from API lookup. Exact API facts
remain in code and docstrings; [Python API lookup](../reference/python-api.md)
shows how to inspect them for the installed version.

## Coding assistance

`AGENTS.md` holds shared project conventions. Portable skills guide code
authoring and run inspection; see
[agent setup](../getting-started/using-coding-agents.md) for discovery and
installation.

Artisan packages the operating guide with the library so an agent can retrieve
instructions for the version it is running. Retrieval does not install a skill
in the agent's host.

Python, CLI, and MCP inspection share validation, response models, and size
limits in `artisan.inspection`. Skills guide evidence selection and
interpretation. Local inspection needs no server; the optional adapter serves
MCP clients. Neither interface launches or cancels pipelines. See
[local inspection](../how-to-guides/inspecting-evidence.md)
and [connecting MCP](../how-to-guides/connecting-mcp.md).

Size limits keep responses small enough to return to an agent. They do not
limit the population assessed by a reader or its memory use. Explicit local
[evidence exports](../how-to-guides/exporting-evidence.md) preserve complete
assessment and comparison reports when a bounded response is insufficient.
