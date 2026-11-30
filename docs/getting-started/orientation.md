# Orientation

Artisan connects reusable operations through typed artifacts. It records
execution history and declared lineage so you can inspect results and use their
relationships in later computations.

---

## How these docs are organized

| Kind | When to use it | What you'll find |
|------|---------------|------------------|
| **Tutorials** | Learn by running examples | Interactive notebooks; start here if you're new |
| **How-to Guides** | Complete a specific task | Recipes that assume you know the basics |
| **Concepts** | Understand behavior and tradeoffs | Explanations of the framework's design |
| **Reference** | Look up a fact | Terminology, public APIs, and links to source and docstrings |

---

## Core concepts

### Artifacts

An **artifact** is data identified by its content. Artisan computes its ID from
its type, canonical payload, and metadata that defines its identity. Identical
artifacts produce the same ID; equal bytes in different types remain distinct.
You can edit a draft until finalization records its durable state, allowing later
changes to be detected.

Artisan provides five built-in artifact types:

| Type | Class | Purpose |
|------|-------|---------|
| `csv` | `CSVArtifact` | CSV content stored as bytes, with columns and row count |
| `metric` | `MetricArtifact` | Computed measurements (JSON-serializable key-value pairs) |
| `config` | `ExecutionConfigArtifact` | JSON parameters, optionally containing artifact references |
| `file_ref` | `FileRefArtifact` | Complete files of any size, including existing inputs and generated outputs, at verified local or object-store locations |
| `appendable` | `AppendableArtifact` | Individual records stored in a shared JSONL file |

NOTE: Could we just say you can create custom artifact types and keep the how-to
link? The guide already explains registration and how workers load the types.

Custom artifact types use the `ArtifactTypeDef` registry. Configure their
application modules so workers and readers can load the registrations; see
[creating artifact types](../how-to-guides/creating-artifact-types.md).

See [Artifacts and Content Addressing](../concepts/artifacts-and-content-addressing.md)
for identity and finalization rules.

### Operations

An **operation** is a Python class that consumes artifacts and produces
artifacts. Operations declare typed input and output specifications via
`InputSpec` and `OutputSpec`. The runner selects worker placement; a command's
`Environment` selects its tool software independently.

There are two kinds:

NOTE: Could we distinguish creators and curators with an example of each,
such as transforming a dataset and selecting which datasets continue?
Ingestion can also create artifacts. The lifecycle details can go in the
operations guide. Would a small PROV-style diagram help introduce the graph
here? It could show an operation consuming and producing artifacts alongside
the link from an output to its parent, as in the provenance guide.

- **Creator operations** run computation (external tools, GPU work) in a
  three-phase lifecycle: `preprocess`, an execute function or command, and
  `postprocess`. Each execution uses a working directory for its files.
- **Curator operations** perform metadata work (filtering, merging,
  ingesting) through `execute_curator` in a provider-placed worker, without the
  creator's three-phase working directories.

The framework ships with example creators (`DataGenerator`, `DataTransformer`,
`MetricCalculator`) and built-in curators (`Filter`, `Merge`, `IngestFiles`,
`IngestCSV`, `IngestPipelineStep`).

Bundle operations you repeatedly run together, such as transform followed by
scoring, into a **composite**. A `CompositeDefinition` declares inputs and outputs
and connects its creators through `compose()`. Their calls share one worker per
input unit. Only the composite's selected outputs and required support persist,
under one outer cache and provenance boundary.

NOTE: The transform-and-score example already explains why someone would
bundle operations. Could we stop there and leave `compose()`, workers, and
caching to the linked concepts page?

See [Operations Model](../concepts/operations-model.md) and
[Composites and Composition](../concepts/composites-and-composition.md).

### Pipelines

NOTE: Could this section describe how one step’s output feeds the next
and point readers to the first pipeline tutorial for runnable code?

A **pipeline** is a directed acyclic graph (DAG) of steps. `PipelineManager`
handles dispatch, caching, and publishing completed results:

```python
from artisan.orchestration import PipelineManager
from artisan.operations.examples import DataGenerator, DataTransformer

pipeline = PipelineManager.create(
    name="example",
    delta_root="runs/delta",
    staging_root="runs/staging",
)
output = pipeline.output

pipeline.run(DataGenerator, name="generate", params={"count": 4})
pipeline.run(
    DataTransformer,
    name="transform",
    inputs={"dataset": output("generate", "datasets")},
)
result = pipeline.finalize()
```

Each `run()` call executes a step, and `output("step_name", "role")` creates a
reference to the output role of a specific step attempt. Artisan resolves the
reference when the consumer prepares its inputs. The default runner uses local
processes. Configure a runner per pipeline or per step to use another provider.

See [Execution Flow](../concepts/execution-flow.md) for how a step runs.

### Provenance

The framework records **dual provenance**:

- **Execution provenance** records what computation happened — which operation
  ran, when, with what parameters, and whether it succeeded.
- **Artifact provenance** records which input artifacts produced which output
  artifacts, forming a derivation graph across the entire pipeline.

NOTE: Could we show what a reader can do with these records here? For example,
which run produced a measurement, and which dataset did it come from? The
linked provenance guide covers the API details below.

Operations declare required parent roles through `derives_from` and supply
exact parents for every derived output in `ArtifactResult.lineage`. Artisan
validates and records those declarations. Root outputs explicitly have no
parents. Optional matching helpers are called by operations, never executors.

See [Provenance System](../concepts/provenance-system.md) for lineage declarations
and queries.

### Storage

Artisan stores artifact records, execution history, and provenance in **Delta
Lake** tables. Small payloads live in those tables; externally backed artifact
types retain verified references to separate files.

Workers stage results as Parquet files. The orchestrator writes the affected
tables and records when the complete logical commit is accepted. Each table has
its own Delta transaction; readers use the logical completion record to avoid
exposing incomplete writes across tables.

Use Artisan's inspection helpers and `ArtifactStore` to read accepted results.
For example, after running the pipeline above:

NOTE: again, probs no api details. simplify.

```python
from artisan.visualization import inspect_step

inspect_step(
    "runs/delta",
    step_number=1,
    pipeline_run_id=pipeline.config.pipeline_run_id,
)
```

Selecting a run includes the outputs it reused from earlier runs. See
[Inspect Pipeline Results](../how-to-guides/inspecting-provenance.md) for run
selection and provenance queries.

For queries with validated inputs and size-limited responses, use
[local evidence inspection](../how-to-guides/inspecting-evidence.md) from Python
or the CLI. The installed operating guide helps an agent select runs, interpret
missing evidence, and apply explicit assessment or comparison criteria.

See [Storage and Delta Lake](../concepts/storage-and-delta-lake.md) for persistence
and recovery guarantees.

---

## Where to go next

| Goal | Page |
|------|------|
| Agent-assisted development | [Using Coding Agents](using-coding-agents.md) |
| Build your first pipeline hands-on | [Tutorials](../tutorials/index.md) |
| Learn the framework in depth | [Concepts](../concepts/index.md) |
| Task-oriented recipes | [How-to Guides](../how-to-guides/index.md) |
