# Composites and Composition

A composite runs several creators under one persistence and cache boundary.
It selects public outputs while its children keep their normal lifecycle and
lineage declarations. Intermediate artifacts can remain temporary.

## Anatomy of a CompositeDefinition

A composite declares input/output roles and a `compose(ctx)` method. The method
builds a deterministic plan using `ctx.input`, `ctx.call`, and `ctx.output`.
References describe connections; they are not futures or artifact values.
The [writing guide](../how-to-guides/writing-composite-operations.md) contains a
complete transform-and-score example.

## How compose() wires operations

`ctx.call` connects a creator or nested composite to input references and
parameters. Its returned `CompositeCall.output(role)` supplies a reference for
another call. `ctx.output(role, ref)` exposes a stream at the outer boundary.
An ordered list of references concatenates streams without deduplicating them.

Parameter-dependent loops can build a fixed sequence of calls. Reading the
contents of a future output to decide the next call is outside this plan model.
Creator children require static input roles. If a child pairs inputs, use ZIP
or CROSS_PRODUCT. Submit curators and operations that use NAME,
ANCESTOR_DESCENDANT, or COMMON_ANCESTOR grouping at the pipeline level.

## How a composite executes

For each input unit, one worker runs the composite's children sequentially:

```mermaid
flowchart LR
    I[Committed input] --> A
    subgraph W[One worker, one composite execution]
        A[Transform lifecycle] --> B[Measure lifecycle]
        A -. command .-> E1[Tool environment A]
        B -. command .-> E2[Tool environment B]
    end
    B --> R[Selected data and metrics]
    R --> P[One accepted boundary result]
```

Preprocess, postprocess, and native Python execute in the worker environment.
Each command can use its own prepared tool environment. Starting a command
process does not install its dependencies again. The runner places workers
locally, on Modal, or in a Slurm allocation.

Calls selecting the same environment and execution target share one prepared
installation and one resolved target for the submission. The installation is also
reusable by other pipelines. Commands still start separate processes; shared
software does not imply shared Python memory or a resident model.

### Defaults belong to the submitted boundary

A composite may declare `runner_resources`, `batch_strategy`, and `group_by`
defaults, plus the class-level flags `independent_input_streams` (allows root
input roles of different lengths; cannot be combined with `group_by`) and
`shared_input_roles` (required singleton input roles attached once to every root
partition outside pairing). Supplied fields on `pipeline.run(Composite, ...)`
override the resource, batching, and grouping defaults for the outer step. The
author chooses one worker allocation; child resource requests are not
automatically combined. `ctx.call` has no runner or cache settings.

A nested composite expands inside its parent, so its own outer defaults do not
change the parent's units, grouping, or worker allocation. Creator children retain
their own scientific invocation behavior and tool software. Use `Params` for
choices that change the calls in a composition.

### Submission and waiting

`pipeline.submit` returns a `StepFuture`; `.result()` returns its `StepResult`.
`pipeline.run` waits and returns that result directly. Both accept operations
and composites. Their output references identify an exact attempt and store,
so a completed result can feed another run in the same store. See
[reusing another run](../how-to-guides/building-a-pipeline.md#reuse-another-run).
Cancellation applies to the submitted boundary and waits for
owned work to close; an unavailable closure acknowledgement remains uncertain.

## Persistence, lineage, and caching

Artifact retention follows one three-bucket boundary across operations and
composites:

- **Persisted scientific artifacts:** Only outputs declared on the outer
  submitted step (`ctx.output` for composites) plus support artifacts
  transitively referenced by those outputs through
  `ArtifactTypeDef.reference_policy()` commit to the store.
- **Ephemeral intermediates:** Unexported composite child outputs and callback
  outputs not re-emitted on the outer step remain temporary in worker memory or
  scratch. Artisan projects lineage across discarded intermediates to preserve
  ancestry between retained inputs and outputs, while keeping direct
  relationships distinct from collapsed ancestry.
- **Diagnostics only:** Execution timings, `CommandRecording`, bounded
  `tool_output`, GPU/resource observations, failure logs, and replay snapshots
  live under `_artisan/diagnostics/` and are excluded from `PublicationExport`.

Preview a composite's persisted outer outputs and compiled child wiring
(`composition.exports` and `composition.ephemeral_outputs`) before running via
`artisan.registry.describe(Composite, params=...)` or
`artisan op describe <name> [--params JSON]`.

For prediction followed by measurement, export the structure and its metric to
keep their direct relationship. For repeated refinement, export the final
structure and the metric your operation associates with it. The metric may
contain values from many iterations without retaining each intermediate structure
or introducing a special metric category.

Each accepted unit has one cache result for the whole submitted operation or
composite. Children have no independent cache or recovery checkpoint. A worker
can process several units in order; each unit still has its own acceptance and
cache identity. Split work into separate pipeline steps when an intermediate
must be durable and independently reusable.

## What about running everything in one allocation?

All children of one composite unit already share a worker. Use
`batch_strategy.units_per_worker` to group compatible units into an ordered
worker assignment (on Modal, grouped units share an ephemeral transfer volume
and run one sequential remote `Cls` call per unit). `artifacts_per_unit`
controls the input partition and therefore the persistence/cache boundary.
Changing worker packing does not change which scientific inputs belong to a
unit.

## Nesting composites

Nested composites expand inside the outer plan. They can organize authoring
without adding worker, persistence, or cache boundaries. See the
[nesting guide](../how-to-guides/writing-composite-operations.md#author-composite-nesting).

## Relationship to operations

An operation implements a transformation's lifecycle. A composite connects
transformations and chooses outputs. Submit either through `PipelineManager.run`
or `submit`. Use [`run_operation`](../how-to-guides/writing-creator-operations.md#call-operation-directly)
with caller-owned scratch files or `Executor.run` to let Artisan manage scratch
and carry context across sequential calls. Both direct APIs return results in
memory.

When a creator needs to compute arguments from intermediate results and then
invoke another creator or a static `CompositeDefinition`, use a
[`CalledOperation`](../how-to-guides/writing-creator-operations.md#select-calls-through-run-configuration)
(configured operation call). The parent calls `run_operation(selection_key=...)`,
receives each inner result in memory, and declares its own outputs and lineage.
Callees whose declared command environments match the parent worker run
in-process; foreign-environment callees run in isolated local child workers or
remote Modal `CallbackWorker` deployments and accept optional
`runner_resources` overrides. Inside a prepared command subprocess with
`calls_operations = True`, `run_operation(selection_key=...)` calls back to the
parent worker over Unix-socket IPC (`ARTISAN_CALLBACK_*`), and the parent worker
routes the call. Nesting is limited to depth 1 (callees cannot declare
`calls_operations = True` or nest `called_operations`). Inner `CalledOperation`
calls share the parent step's outer cache and recovery boundary; they have no
independent child cache or recovery checkpoint. A static composite uses its
declared wiring to select outputs and project lineage from child results.

Direct calls, executor sessions and pipeline workers share plan interpretation,
operation phases, artifact validation and in-memory lineage construction. Direct
calls partition their supplied input streams; pipeline workers consume partitions
already admitted by the controller. The pipeline records admission before
computation, seals results while their files remain available, and accepts the
completed delivery afterward. These storage and ownership steps surround the
shared computation.
