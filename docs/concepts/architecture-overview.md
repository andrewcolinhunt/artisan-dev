# Architecture Overview

Artisan runs operations on typed artifacts and records their results and
declared lineage. Operations define the work, workers execute it, and the
orchestrator sequences steps and commits accepted results.

---

## The core idea

A pipeline is a sequence of steps. Each step runs an operation on a batch of
artifacts and creates or routes artifacts. Artisan resolves inputs, dispatches
work, tracks provenance, checks caches, and commits results to durable storage.
The operation supplies its computation, output names, and exact parent declarations.

```
You write:   "Run this operation on these datasets"
                      │
Framework handles:    resolve + verify + group inputs → check cache → dispatch
                      → materialize inputs → run operation → validate declared lineage
                      → stage results → complete a logical Delta Lake commit
```

## Five layers

The main packages separate data models, operations, persistence, worker
execution, and orchestration:

```
┌──────────────────────────────────────────────────────────┐
│  Orchestration                                           │
│  Coordinates step sequencing, caching, dispatch, commit  │
└──────────────────────┬───────────────────────────────────┘
                       │
┌──────────────────────▼───────────────────────────────────┐
│  Execution                                               │
│  Runs operations on workers: sandbox, materialize,       │
│  lifecycle phases, lineage capture, result staging       │
└──────────┬───────────────────────────────────┬───────────┘
           │                                   │
┌──────────▼───────────┐  ┌────────────────────▼──────────┐
│  Operations          │  │  Storage                      │
│  Computation         │  │  Delta Lake persistence,      │
│  with declared I/O   │  │  content-addressed files,     │
│                      │  │  cache lookup                 │
└──────────┬───────────┘  └────────────────────┬──────────┘
           │                                   │
┌──────────▼───────────────────────────────────▼──────────┐
│  Schemas                                                │
│  All data models: artifacts, provenance, specs, config   │
└─────────────────────────────────────────────────────────┘
```

Creators receive prepared inputs without needing store access. Curators receive
an `ArtifactStore` for collection queries. Both can be tested directly, while
pipeline tests also exercise dispatch, validation, and persistence.

---

## The orchestrator-worker split

The **orchestrator** coordinates one pipeline run. **Workers** execute its
operations, potentially on different machines. Workers write isolated staging
files; the orchestrator owns shared store writes.

```
 Orchestrator                            Workers
┌─────────────────┐                     ┌──────────────────────┐
│ Resolve inputs  │   Admitted unit     │ Materialize inputs   │
│ Check cache     │ ──────────────────► │ Run operation phases │
│ Batch + dispatch│   (what to run)     │ Capture lineage      │
│                 │                     │ Stage results        │
│ Collect results │ ◄────────────────── │                      │
│ Commit to Delta │   staged Parquet    └──────────────────────┘
└─────────────────┘   files
```

An admitted scientific unit binds the compiled operation or composite, exact
input occurrences, parameters, and selected software. When configuration
selects additional creator calls, admission also captures those choices and
their fixed parameters. Dispatch configuration supplies storage and working
locations. A curator has its own admitted store-bound request. Both use the
same controller acceptance rules.

Incomplete worker output is not accepted as a successful result. Recovery can
finish verified output only after the controller has recorded its acceptance claim. The orchestrator writes the
tables and marks each logical commit complete; supported Artisan readers expose
its rows only after completion. See
[crash recovery](storage-and-delta-lake.md#storage-crash-recovery).

### Step runners

A runner places a worker and retains ownership of its transport and processes.
Artisan supplies `LocalRunner` and an optional Modal runner. External providers
use the contracts exported by `artisan.orchestration.runner_api`.

| Runner | Worker placement |
| --- | --- |
| Local | Owned processes on the controller's host |
| `artisan.modal.ModalRunner` | Prepared worker image on Modal |
| `artisan-submitit` | Scheduled Slurm allocation |

Each execution unit has its own result handle. A worker may run several compatible
units sequentially, and its owner remains active until shared resources close.
Result delivery and worker closure are separate facts. The worker uses the shared
Artisan lifecycle; providers do not implement their own persistence rules.

The controller can cancel a pipeline or target one dispatched creator unit
while its siblings continue. Confirmed cancellation requires evidence that
the target never started or that its work stopped. See
[Error Handling](error-handling.md#cancellation-and-uncertain-cleanup).

---

## How a step executes

For a creator step, the controller dispatches work, workers execute it, and the
controller verifies and commits each accepted unit. It publishes the step's
output selection once the unit outcomes are known.

```
         Orchestrator                 Worker                    Orchestrator
  ┌──────────────────────┐  ┌───────────────────────┐  ┌────────────────────────┐
  │  DISPATCH            │  │  EXECUTE              │  │  COMMIT                │
  │                      │  │                       │  │                        │
  │  1. Resolve refs     │  │  1. Create sandbox    │  │  1. Collect staging    │
  │  2. Compute cache key│──│  2. Materialize inputs│──│  2. Write table effects│
  │  3. Check cache      │  │  3. Preprocess        │  │  3. Complete commit    │
  │  4. Batch + dispatch │  │  4. Execute operation │  │  4. Return StepResult  │
  │                      │  │  5. Postprocess       │  │                        │
  │                      │  │  6. Capture lineage   │  │                        │
  │                      │  │  7. Stage to Parquet  │  │                        │
  └──────────────────────┘  └───────────────────────┘  └────────────────────────┘
```

Dispatch validates stored inputs before cache lookup or worker execution.
The controller verifies staged results and marks each logical commit complete last.
Each Delta table write is atomic; Artisan's completion filter coordinates
visibility across tables. Raw Delta reads bypass that filter.
See [Execution Flow](execution-flow.md) for each phase.

The runner places the complete worker lifecycle. A plain `execute_function`,
preprocess, and postprocess use the worker's Python environment. A command or
`run_function_as_command` operation uses a managed subprocess in its prepared tool
environment. The same locked Pixi definition can supply native, OCI, and
Apptainer targets; provider preparation happens before submission. See
[Configure Execution](../how-to-guides/configuring-execution.md) and
[Op Container Images](../how-to-guides/op-container-images.md).

---

## The building blocks

### Artifacts: immutable, content-addressed data

An **artifact** is typed data identified by a hash of its type, canonical content,
and semantic metadata. Identical artifacts share a stored content row; changing
their content creates a new identity. Runtime locations and producing step
numbers stay outside that identity.

For built-in and custom types, external locations, and finalization, see
[Artifacts and Content Addressing](artifacts-and-content-addressing.md).

### Operations: computation with declared I/O

An operation declares its inputs, outputs, parameters, and the exact parents of
its new artifacts. Pipeline code selects its runner and scheduling configuration.
The framework provides two types:

- **Creators** run computation through `preprocess`, an execute phase, and
  `postprocess`, with a working directory for each phase.
- **Curators** filter, merge, or ingest artifacts through `execute_curator` in
  a provider-placed worker with an admitted store view.

See [Operations Model](operations-model.md) for their contracts and lifecycle.

### Provenance: dual tracking system

**Execution provenance** records an execution's configuration, inputs, and
outputs. **Artifact provenance** records each output's exact parents. A batch's
input and output lists do not reveal those relationships, so the operation
must declare them.

For declarations, matching helpers, parent groups, and traversal, see
[Provenance System](provenance-system.md).

### Storage: Delta Lake and artifact locations

Delta Lake tables store artifact content, metadata, provenance, and execution
history as Parquet files on local or object storage. Local pipelines need no
database service. External artifact bytes remain at separately recorded,
verified locations.

`ArtifactStore` and `ProvenanceStore` expose accepted results. For table layout,
commit visibility, and recovery, see
[Storage and Delta Lake](storage-and-delta-lake.md).

### Composites: reusable compositions of operations

A **composite** declares reusable creator wiring, such as transform-then-score,
in a `CompositeDefinition.compose()` method. Its children run in one worker per
input unit, under one persistence and cache boundary. It selects the outputs to
retain; Artisan derives their lineage from the children's ordinary declarations.
See [Composites and Composition](composites-and-composition.md) for boundaries and
[Writing Composite Operations](../how-to-guides/writing-composite-operations.md)
for a complete example.

---

## Synchronous and asynchronous execution

`pipeline.run()` waits for a terminal `StepResult`. `pipeline.submit()` captures
the parameters and input references, records a pending attempt, and returns a
`StepFuture`. You can wire its declared outputs into the next submission while
the first step is still running. The queued step waits for its predecessors in
this run, verifies inputs, and checks the cache. Call `result()` to wait for
completion.

The current manager uses a single-worker step executor: separate steps execute
serially, while a creator step can dispatch its batches to parallel workers.
An asynchronous completion handle does not imply concurrent independent steps.
Composite submission follows the same preparation and waiting rules.

`pipeline.finalize()` waits for outstanding futures and shuts down the executor.
See [Build a Pipeline](../how-to-guides/building-a-pipeline.md) for usage and
[Python API](../reference/python-api.md) for method definitions.

---

## Support packages

Supporting packages provide:

- **`utils`** — hashing, managed commands, paths, and logging.
- **`visualization`** — provenance graphs, result inspection, outcome assessment,
  run comparison, and timing analysis.
- **`inspection`** — size-limited queries shared by Python, the CLI, and the
  optional MCP server, plus operating guidance and report exports.
- **`provenance`** — graph traversal for ancestry queries, input pairing, and
  visualization.

Inspection reads recorded evidence; it does not schedule work. Python and CLI
callers need no MCP server. The MCP adapter exposes the same queries to clients
that use that protocol. See
[local inspection](../how-to-guides/inspecting-evidence.md) for discovery and
paging, and [complete evidence exports](../how-to-guides/exporting-evidence.md)
to save an assessment or comparison beyond the response-size limit.

---

## Putting it together

For a pipeline that generates and transforms three datasets:

```text
DataGenerator → three CSV artifacts → DataTransformer → three transformed artifacts
```

1. The orchestrator dispatches `DataGenerator` as step 0. Its worker produces
   datasets A, B, and C, declares them as roots, and stages the validated artifacts.
2. The orchestrator commits step 0 and returns output references.
3. Step 1 resolves those references to three artifact IDs, verifies the inputs,
   checks the cache, and dispatches `DataTransformer` on a miss.
4. The transformer produces D, E, and F and declares their exact parents:
   A→D, B→E, and C→F. Its worker stages the artifacts and edges together.
5. The orchestrator commits step 1. The transformed artifacts become available.

On a rerun, matching accepted work may be reused according to the cache policy.
See [Build a Pipeline](../how-to-guides/building-a-pipeline.md) for the runnable
version.

---

## Where to go next

| If you want to... | Read |
|--------------------|------|
| Understand the operation lifecycle | [Operations Model](operations-model.md) |
| Understand artifact types and hashing | [Artifacts and Content Addressing](artifacts-and-content-addressing.md) |
| Understand lineage tracking | [Provenance System](provenance-system.md) |
| Understand the execution phases in detail | [Execution Flow](execution-flow.md) |
| Understand the storage layer | [Storage and Delta Lake](storage-and-delta-lake.md) |
| Understand design rationale | [Design Principles](design-principles.md) |
| Build your first pipeline | [First Pipeline Tutorial](../tutorials/01-getting-started/01-first-pipeline.ipynb) |
| Look up terminology | [Glossary](../reference/glossary.md) |
