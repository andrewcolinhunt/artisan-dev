# Architecture Overview

Artisan runs operations on typed artifacts and records their results and
declared lineage. Operations define the work, workers execute it, and the
orchestrator sequences steps and commits accepted results.

---

## The core idea

Operations define typed inputs, outputs, computation, and exact parent
declarations. Artisan separates running an operation from persisting a pipeline
step:

- **Direct execution (`run_operation`, `Executor`)** invokes a creator or
  composite directly in Python, running its lifecycle and lineage validation in
  memory without Orchestration or Storage.
- **Tracked pipelines (`PipelineManager`)** sequence steps over batches of
  artifacts, adding input admission, caching, batching, remote worker dispatch,
  and durable Delta Lake commits.

```
Direct in Python:     materialize inputs → run operation → validate declared lineage
                      → return finalized artifacts in memory

Tracked pipeline:     resolve + verify + group inputs → check cache → dispatch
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
│  Runs operations directly in Python or on workers:       │
│  sandbox, materialize, lifecycle phases, lineage capture │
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

Because Execution does not require Orchestration or Storage to run a creator or
composite, `run_operation` and `Executor` call the Execution layer directly in
Python and return finalized outputs in memory. `PipelineManager` in
Orchestration adds admission, caching, batching, remote dispatch, result
staging, and durable Delta Lake commits. Curators receive a read-only view of the
store for collection queries and run as top-level pipeline steps.

(layers-depend-downward-only)=
Application packages supply their own artifact types and operations through
the [public Python API](../reference/python-api.md). Load the package’s
[registration modules](../how-to-guides/configuring-execution.md#load-application-definitions-in-every-process)
in the workers and readers that use its definitions. This keeps field-specific
code in the application and allows Artisan’s internal modules to change.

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
selects additional creator or static `CompositeDefinition` calls through
`CalledOperation`, admission also captures those choices, their fixed
parameters, and any `runner_resources` overrides for isolated or remote
callees (nested callbacks beyond depth 1 are rejected). Dispatch configuration
supplies storage and working locations. A curator step is one unit that is admitted
and accepted like a creator unit. Its worker also gets a read-only view of the store.

Incomplete worker output is not accepted as a successful result. Recovery can
finish verified output only after the controller has recorded its acceptance claim. The orchestrator writes the
tables and marks each logical commit complete; supported Artisan readers expose
its rows only after completion. See
[crash recovery](storage-and-delta-lake.md#storage-crash-recovery).

### Step runners

A runner places a worker and retains ownership of its transport and processes.
Artisan supplies `LocalRunner` (creators, composites, and curators) and an
optional `ModalRunner` (creators and composites only: it implements
`AssignmentRunner`, not `CuratorRunner`). External providers use the contracts
exported by `artisan.orchestration.runner_api`.

| Runner | Worker placement |
| --- | --- |
| `LocalRunner` | Owned processes on the controller's host |
| `artisan.modal.ModalRunner` | Pre-deployed Modal `Cls` workers (`AssignmentWorker`, plus `CallbackWorker` for isolated callees) bound with call-time `Cls.with_options()` over ephemeral Modal v2 volumes |
| `artisan-submitit` | Scheduled Slurm allocation |

(scale-is-transparent)=
Each execution unit has its own result handle. A local or Slurm worker may run
several compatible units sequentially; Modal invokes one store-blind single-unit
remote call per unit sequentially over a shared ephemeral transfer volume, and
the group's owner remains active until shared resources close. Result delivery
and worker closure are separate facts. The worker uses the shared Artisan
lifecycle; providers do not implement their own persistence rules.

Scheduling, filesystem access, credentials, and evidence of cancellation
depend on the provider. Verify the application and its required tools in each
target environment.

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
history as Parquet files on the local filesystem (enforced by
`require_local_storage()`). Pipelines need no database service. External
artifact bytes remain at separately recorded, verified locations.

`ArtifactStore` and `ProvenanceStore` expose accepted results. For table layout,
commit visibility, and recovery, see
[Storage and Delta Lake](storage-and-delta-lake.md).

### Composites: reusable compositions of operations

A **composite** declares reusable static creator wiring, such as
transform-then-score, in a `CompositeDefinition.compose()` method. Its children
run in one worker per input unit, under one persistence and cache boundary (or
directly in memory via `run_operation` and `Executor`). It selects the outputs
to retain; Artisan derives their lineage from the children's ordinary
declarations. When a multi-step method needs a data-dependent loop that inspects
intermediate results to choose arguments for the next call, a creator can invoke
other creators or static `CompositeDefinition`s through configured
[`CalledOperation`](../how-to-guides/writing-creator-operations.md#select-calls-through-run-configuration)
parameters under the parent step's cache and persistence boundary, with
optional `runner_resources` overrides for isolated or remote callees (depth-1
nesting only). See
[Composites and Composition](composites-and-composition.md) for boundaries and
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
| Understand tradeoffs and current boundaries | [Positioning and Design Approach](../reference/positioning.md) |
| Build your first pipeline | [First Pipeline Tutorial](../tutorials/01-getting-started/01-first-pipeline.ipynb) |
| Look up terminology | [Glossary](../reference/glossary.md) |
