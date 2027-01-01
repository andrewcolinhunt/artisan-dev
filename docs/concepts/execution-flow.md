# Execution Flow

`pipeline.run()` prepares inputs, reuses eligible cached work, dispatches the
remaining execution units, and commits their results. Workers stage isolated
files; the orchestrator decides which results become visible to readers and
downstream steps. For direct, unpersisted execution in Python (`run_operation`
and `Executor`), see [Operations Model](operations-model.md) and
[Composites and Composition](composites-and-composition.md).

---

## Three phases, two roles

```text
  Orchestrator                   Workers                     Orchestrator
┌────────────────────┐      ┌────────────────────┐      ┌──────────────────────┐
│ Dispatch           │      │ Execute            │      │ Commit               │
│                    │      │                    │      │                      │
│ Resolve inputs     │      │ Materialize inputs │      │ Verify unit receipt  │
│ Partition units    │      │ Preprocess         │      │ Check cancellation   │
│ Resolve software   │      │ Run authored hook  │      │ Accept each unit     │
│ Admit units        │      │ Postprocess        │      │ Settle unit outcomes │
│ Check cache        │      │ Validate lineage   │      │ Publish step result  │
│ Launch cache misses├─────►│ Stage outputs      ├─────►│ Return StepResult    │
└────────────────────┘      └────────────────────┘      └──────────────────────┘
```

The diagram follows a creator. A curator worker calls `execute_curator`
with the admitted input roles and a view of the store. A creator unit can be accepted
while its siblings are still running. The step’s published result determines
which outputs downstream steps can use. See
[Architecture Overview](architecture-overview.md#the-orchestrator-worker-split).

## Follow one generator step

When you call `pipeline.run(DataGenerator, ...)`, the manager submits the step
and waits for its future. Submission validates the request, records the pending
attempt and captures the generator’s plan. The queue starts one step at a time.
The generator has no input roles, so it can run immediately.

The attempt resolves the worker software and records which units may run. A
whole-step cache hit can supply the result immediately. Otherwise the attempt
checks individual units for reuse and sends the remaining units to the runner.
The runner can launch several worker packs for one step.

On a cache miss, the worker preprocesses inputs and calls the generator’s
`execute_function`, which writes CSV files. Its `postprocess` method returns
CSV artifact drafts with the `datasets` role. The worker validates lineage,
stages the result and returns a receipt. As each unit finishes, the controller
checks its receipt and cancellation status and asks the store to accept it.

Once the unit outcomes are settled, the store publishes the step’s selected
outputs. A transform wired with `generated.output("datasets")` reads that
selection from the exact generator attempt. A reference made earlier through
the generator’s future selects the same attempt and waits for that selection.

### Where to follow a creator in the source

| Start at | What to look for |
| --- | --- |
| `PipelineManager.submit` | The manager captures the caller's choices and upstream references in one `CapturedStepRequest`. The queue records a pending attempt before compiling the creator. |
| `UnitStep.execute` | Each `UnitInputs` contains the ordered input occurrences and their artifacts. The coordinator authorizes the units, checks for reuse and reserves worker launches. |
| `invoke_operation` in `execution/invocation.py` | Follow preprocess, routing and postprocess. The router calls `execute_function` in the worker or runs a managed command. Postprocess receives collected execute files and return values alongside the original input occurrences. |
| `RetainedCommitter.accept` | The store verifies the worker's receipt and staged files before committing a unit. |
| `RetainedStepResults.publish_step_result` and `outputs` | The store records the selected outcomes for this step attempt. A downstream reference reads the selected members of its role after publication completes. |

## Dispatch: preparing work

### Input resolution

When a step receives an `OutputReference` (the lazy pointer returned by
`step.output("role")` on a `StepResult` or `StepFuture`), the orchestrator
resolves the selected step attempt's accepted output occurrences. Their order,
multiplicity, and producer attribution survive downstream use: equal content
from two producers is still two occurrences. Explicit caller-provided lists
also retain their order and duplicates for pairing and batching.

Resolution is only the first part of input preparation. The orchestrator also
loads each ID's concrete type, rejects missing or contradictory index entries,
hydrates enough content to validate stored identities, verifies external bytes,
and applies the operation's grouping strategy. Both cache levels and worker
dispatch consume this same prepared snapshot. The runner resolves the required
worker and tool software before cache lookup; normal execution cannot install
dependencies or deploy missing targets.

**Empty input handling.** If the caller supplies input roles and all resolve
empty, Artisan skips the step and records `empty_inputs`. If one of several
paired roles is empty, no units remain and Artisan records `no_outer_work`.
Later steps still run; those that receive only empty inputs are skipped too. A
generator with no supplied inputs always runs.

### Multi-input pairing

The orchestrator pairs multiple input roles before batching, so batch
boundaries respect paired groups. The operation's `group_by` selects `ZIP`,
`ANCESTOR_DESCENDANT`, `COMMON_ANCESTOR`, `CROSS_PRODUCT`, or `NAME`; see
[Pairing strategies](operations-model.md#pairing-strategies) for their matching
rules, unmatched or misplaced inputs, and ambiguity handling.

Creators can declare a shared singleton input, such as a reference artifact.
Artisan adds it to each group after pairing the other roles. Curators such as
`Filter` receive tables and apply their own matching rules.

### Two-level caching

Artisan can reuse a whole step or individual execution batches.

**Step-level cache** matches the admitted recipe, input partitions, and resolved
software against an eligible terminal step. A hit skips worker dispatch and
records the selected source result under a fresh attempt in the current run.
It never reuses the source step-run ID.

**Execution-level cache** checks each admitted scientific unit. Its identity
includes the compiled recipe and parameters, exact input semantics, and resolved
software. A hit selects an accepted source delivery while other units may
execute. Whole-step and per-unit reuse retain the source's ordered outputs.

A reused output names two things: the delivery that computed it, and the unit of
the current run that accepted it. Lineage pairing and associated artifacts follow
the inputs of the accepting unit, so they give the same answers as a run without
reuse. The records still say which step attempt computed the result.

Input identity includes role, order, type, content ID, and frozen associations
and references. It leaves out which step or run produced an input, so an input
computed again with equal content still matches. The content ID covers an
artifact's name and metadata as well as its bytes. Each admitted unit stores the
key made from this identity, and a lookup compares stored keys.

```
prev = pipeline.run(definition=PrevOp, ...)
pipeline.run(definition=MyOp, inputs={"data": prev.output("data")})
    │
    ▼
resolve -> type-check -> verify -> group
    |
    v
whole-step lookup = recipe + prepared units + qualified software
    │
    ├── HIT:  link current step to source executions; return cached outcome
    │
    └── MISS: batch → per-batch:
                  │
                  unit lookup = recipe + exact input semantics + qualified software
                      │
                      ├── HIT:  link current step to cached execution
                      └── MISS: dispatch to worker
```

Every submitted step has a fresh UUID-based attempt ID, regardless of whether
it executes, is cached, is skipped, is cancelled, or fails. Step numbers remain
the logical sequence within a pipeline run. Cache reuse changes neither: the
current step owns its attempt ID and refers directly to existing execution IDs.

An observed `LocalRunner()` environment can run native Python but is not eligible
for durable software cache reuse. Use an explicitly prepared worker when cache
reuse is required. Prepared environments use sliced hashing: `EnvironmentSource`
hashes only the manifest and lock entries for the selected environment and
platform plus captured local source files, so edits to unrelated environments
in the same workspace do not invalidate the cache. On Modal,
`ModalSoftware.software_digest` binds the base image, builder version, Modal
runtime, scientific software selection, GPU count and type, and any remote
callee digests while excluding operational placement settings (`cpus`,
`memory_gb`, `time_limit`, `volumes`, `app_name`, `image_id`, and
`max_containers`). Matching locks alone do not establish equivalence between
native, container, and remote runtime targets.

### Batching and dispatch

Inputs that need execution are partitioned into independently admitted units
for workers. On short computations, preparing working directories, verifying
inputs, and staging outputs can take longer than the computation itself.
Batching lets several artifacts share the setup cost.

**Level 1 batching** (`artifacts_per_unit`) controls how many artifacts each
unit processes. An ML inference operation might set this to 1 (one structure per
GPU job). A metrics calculation might set it to 100 (batch for efficiency).

**Level 2 batching** (`units_per_worker`) controls how many units are grouped
into one sequential pack. Core applies this policy before dispatch: local and
Slurm workers process each packed group in one worker process, while Modal
runs one remote `Cls` call per unit sequentially over a shared ephemeral
transfer volume.

Each admitted unit binds its compiled recipe, exact input snapshot, attempt, and
software selection. Dispatch supplies storage roots, scratch location, and
trusted application modules. The worker environment must contain Artisan and
the installed operation package. Packing several units into one worker changes
process reuse, not their independent persistence or cache boundaries.

---

## Execute: running operations

Workers receive admitted work with exact inputs and software bindings. Creators
and curators use their respective lifecycle paths. A composite's creators execute
inside one worker per unit, under the outer persistence boundary.

### Creator operations: the sandbox lifecycle

Each creator invocation in a pipeline gets its own sandbox in the worker's
scratch directory. Operation code receives paths to these locations:

```
<invocation sandbox>/
    materialized_inputs/    # Input artifacts written to disk
    preprocess/             # Preprocess working directory
    execute/                # Execute output directory
    postprocess/            # Postprocess working directory
    files_outputs/          # Files the operation can return for retention
    tool_output.log         # Captured tool stdout/stderr
```

The framework runs the [three-phase creator lifecycle](operations-model.md#the-creator-lifecycle)
within this sandbox, with two additional runtime steps:

**Materialize inputs** (before preprocess). Inputs that request local files are
materialized in the `materialized_inputs/` directory. Config artifacts are materialized last
because they may contain `$artifact` references that resolve to paths of other
materialized artifacts. Operations can request format conversion at this stage
(e.g., materializing with a different file extension) via the `materialize_as`
field on `InputSpec`.

A non-materialized config can instead request typed references with
`resolve_references=True`. Its `$artifact` markers remain intact, while
`inputs.referenced_artifacts(config)` supplies verified dependency objects and
local files to preprocess and postprocess. The operation packages any dependencies
needed remotely into its declared execute inputs. See
[Read typed config dependencies](../how-to-guides/writing-creator-operations.md#read-typed-config-dependencies).

**Finalize** (after postprocess). The framework computes a versioned ID from
each draft's registered type, canonical content, and semantic metadata. It then
protects durable fields and saves an identity snapshot for later integrity
checks.

The executor removes its scratch files after confirmed cleanup, including after
an operation error. Set `preserve_working=True` to keep them for diagnosis.

### Curator operations: the lightweight path

[Curators](operations-model.md#the-curator-lifecycle) receive input DataFrames
and a read-only view of the store in a provider-placed worker. They do not use the creator's
sandbox, materialization, or three-phase lifecycle. Process isolation lets the
operating system reclaim their memory after execution.

A curator step has one unit that is admitted, accepted, recovered, and reused like a
creator unit. The admission names the producer of each input instead of copying its
content, and says which commits the worker can see. Later commits do not change what a
running curator reads. The controller verifies the content of the inputs, a batch at a
time, before it accepts the result, before it completes an interrupted step, and before
it reuses an earlier result. If a stored row or file was changed or removed, the step
fails.

The result also says whether the curator read more of the store than its inputs. Such a
result is never reused. See
[when a curator is reused](../how-to-guides/writing-curator-operations.md#when-a-curator-is-reused).

File ingestion can return an `ArtifactStreamResult`. The worker converts,
validates, finalizes, and stages one draft before requesting the next. It retains
serialized rows within one shared byte budget, writes unpublished temporary
chunks, and combines each table's chunks into one file before sealing the
complete execution. This extra sequential pass limits memory across tables
during staged writes.

Streaming keeps the whole input list as one execution and cache unit. A failure
before completion accepts none of its converted outputs. Temporary files remain
diagnostic evidence; replay restarts the import from the first file. Earlier raw
FileRef registration is separate and can remain after a failed conversion.
An individual CSV is still read and parsed in full. The memory limit therefore
depends on the largest conversion, bounded staging buffers, and retained input
and provenance metadata. See [streamed curator results](../how-to-guides/writing-curator-operations.md#artifactstreamresult-emit-one-draft-at-a-time).

A killed curator process produces a failed step with available diagnostics.
If the worker left no trustworthy execution result, the controller keeps an
infrastructure diagnostic on the step. Managed commands still require cleanup.

### Composite execution

A [composite](composites-and-composition.md) connects creators inside one worker
per input unit. Each child keeps its preprocess/execute/postprocess methods.
Only the selected outer outputs and required support artifacts are retained;
children do not create separate pipeline steps or cache checkpoints.

### Compute routing

The runner places the worker lifecycle. Preprocess, postprocess, and native
Python execution use that worker's environment. A command can select separate
software through its operation's `Environment.from_pixi` declaration:

```mermaid
flowchart LR
    R[Configured local, Modal, or Slurm runner] --> W
    subgraph W[Worker lifecycle]
        P[Preprocess] --> E[Execute] --> O[Postprocess]
        E -. command process .-> T[Prepared tool environment]
    end
    O --> S[Selected result staged for controller acceptance]
```

Pixi, Docker, and Apptainer provide command runtimes from the same locked software
source. A composite may call tools with different declarations while keeping one
worker. Normal invocation reuses prepared targets and never installs dependencies
or deploys a provider. See [environment preparation](../how-to-guides/execute-environments.md).

A local worker pack has a supervisor for its shared worker process.
Each unit starts its own command supervisor on its first managed command. Units
that run entirely in the worker's Python interpreter need no command supervisor.
When an operation invokes a configured `CalledOperation` with
`run_operation(selection_key=...)`, calls from a Process-2 prepared command
(`calls_operations = True`) travel back to the parent worker over Unix-socket
IPC (`ARTISAN_CALLBACK_*`). The parent worker routes worker-compatible callees
in-process and dispatches foreign-environment callees to isolated local child
workers or remote Modal `CallbackWorker` deployments.

---

## Lineage capture

After postprocess, Artisan validates `ArtifactResult.lineage` against each
output's `derives_from` contract. It finalizes drafts in their original order
and records the declared edges and joint parent groups using exact occurrence
identities. Input pairing and config materialization add no parents.
See [Provenance System](provenance-system.md) for the declaration contract.

---

## Staging: the contract between workers and orchestrator

Workers never write to shared Delta tables. A worker stages selected output
content, flat provenance Parquet files, and required external carrier files into
`staging_root/<pipeline_run_id>/<step_run_id>/unit_<idx>/`, then atomically
writes `done.json` as its final write. The receipt carries the delivery identity
and `done_uri`. The controller validates the staged inventory before committing.

This [staging-commit pattern](storage-and-delta-lake.md#the-staging-commit-pattern)
isolates worker writes and preserves evidence for crash adoption and recovery.
See the storage page for the full directory layout, sharding strategy, and NFS
consistency handling.

### Staging verification

The controller checks `done.json`, staged Parquet schemas and row counts,
carrier sizes, and output contracts before committing. Missing, changed, or
incomplete staged files cannot become an empty successful result. Creator
workers are store-blind: local and shared-filesystem providers stage deliveries
into the configured local `staging_root`, while `ModalRunner` downloads staged
deliveries from the ephemeral transfer volume into local `staging_root` before
controller commit. A scheduler completion message alone is insufficient.

---

## Commit: making results visible

The controller commits completed unit batches bottom-up: external carriers to
`files_root`, deduplicated artifact content and index rows, flat provenance
rows, and finally settled unit rows in `orchestration/units`, followed by
staging cleanup and a terminal row in `orchestration/steps`. Supported readers
pin table versions top-down and filter by settled units; raw Delta reads can
expose uncommitted physical writes from an interrupted commit.
The authoritative sequence is in
[Commit ordering](storage-and-delta-lake.md#commit-ordering).

Commit deduplication reuses identical artifact content by `artifact_id` while
preserving distinct occurrences: new attempts and cache reuse each record their
own settled unit and provenance rows.

### Worker log capture

Runner providers can supply worker stdout/stderr separately from scientific
result delivery. Artisan stores those diagnostics under
`_artisan/worker_logs/<execution_run_id>.log` in the Delta root, keeping sealed
staging immutable. Use
[`inspect_worker_log()`](../how-to-guides/debugging-executions.md#inspect-provider-logs)
to read an exact execution's log, including uncommitted attempts. Failed
executions also get human-readable log files grouped by source execution start
date under `logs/failures/YYYYMMDD/` (UTC). Log delivery is best effort; missing
logs do not block commitment or decide recovery eligibility.

---

## Step tracking

The orchestrator records each step attempt as immutable snapshots in the steps
Delta table. Once API-shape validation accepts a submission, a fresh
`step_run_id` is assigned and `pending` is written before hashing or other
operational work. Execution writes `running`; the attempt then reaches exactly
one terminal status: `succeeded`, `partial`, `failed`, `cancelled`, or `skipped`.
Terminal snapshots never transition again. When a logical step has several
attempts, current-result readers select its newest attempt before checking
whether outputs are available. A newer failure does not reveal an older
successful attempt's outputs. Select an exact `step_run_id` when inspecting
historical results.

The valid lifecycle edges are:

```text
pending -> running -> succeeded | partial | failed | cancelled
       \-> skipped | cancelled
```

This table serves three purposes:

- **Step-level caching** -- lookup requires matching admitted work and verified
  accepted results. `CachePolicy.ALL_SUCCEEDED` selects successful steps;
  `CachePolicy.STEP_COMPLETED` also allows partial steps.
- **Resume** -- opening a recorded run restores its step identities and eligible
  results. Recovery uses recorded acceptance decisions; it cannot infer an
  outcome from arbitrary staging or a worker that merely appears absent.
- **Observability** -- the table records `pipeline_run_id`, operation class,
  parameters, step runner, lifecycle sequence, and timing for every accepted
  attempt.

---

## Error handling across phases

An error's phase determines where Artisan records it:

| Where | What happens | What's preserved |
|-------|-------------|-----------------|
| API-shape validation | Raised immediately in `submit()` | Nothing dispatched, no attempt accepted |
| Operational preparation after acceptance | Attempt becomes `failed` | Fresh attempt ID + error |
| Creator execution or postprocessing | The worker reports the unit failure after confirming cleanup | Diagnostic for the failed call and any recorded phase or command evidence |
| Dispatch or unit infrastructure | Caught in step executor (`AssignmentInfrastructureError` halts new dispatches; under `CONTINUE`, healthy active sibling packs drain and commit) | Failed step + `error` diagnostic + already-accepted or drained healthy sibling commits |
| Local worker process dies or a unit exceeds its time limit | The running unit fails; units that had not started run in a new worker | Results of finished units and other workers, plus the [exit reason](error-handling.md#when-a-local-worker-dies) |
| Commit (orchestrator) | Attempt becomes `failed` | Error plus any physical records already written |

**Recording failures.** Before an execution is sealed, failure-recording errors
are combined with the original error in the returned diagnostic. An error after
seal publication propagates without rewriting the immutable staging evidence.

**Failure logs.** Artisan attempts to write a human-readable log for each
failed execution under
`logs/failures/YYYYMMDD/YYYYMMDDTHHMMSSffffffZ_executionID.log` alongside the
local Delta root, named by the source execution's UTC start time. Creator
scientific failure logs record `Run ID`, `Started`, `Phase`, `Error`, each
`Invocation` call path, and available `Tool Output`.

The default `continue` policy makes a mix of scientific successes and failures
`partial`; `fail_fast` makes an observed failure fail the step. On a closed
unit infrastructure failure (`AssignmentInfrastructureError`), `continue` halts
new dispatches and marks remaining same-pack and queued units failed while
letting healthy active sibling packs drain and commit for audit and cache
reuse, then still publishes the step as `failed`. See
[failure policies](error-handling.md#you-control-the-response) for output
availability and retained evidence.

---

## Cancellation

Request pipeline-wide cancellation with `pipeline.cancel()` or the installed
SIGINT/SIGTERM handlers. The request starts cleanup. Artisan records cleanup
evidence separately from the step's lifecycle status:

| Evidence | Meaning | Step outcome |
| --- | --- | --- |
| `requested` | Cleanup is still being evaluated. | No terminal cancellation outcome yet. |
| `confirmed` | Work never started, or required worker and command cleanup was proved. | `cancelled` |
| `rejected` | Work completed before cancellation could take effect. | Its natural outcome. |
| `unknown` | Artisan cannot prove the required cleanup. | `failed`, with no outputs exposed by the step. |

### Cancel one dispatched unit

The submitting `PipelineManager` can call `pipeline.cancel_unit(attempt)` with
an exact identity from `future.dispatched_attempts()`. This read-only tuple is
a snapshot of the units dispatched so far. It is empty before launch
and for cache-only steps. A curator step has one unit. Select a unit by its
`attempt.assignment.unit_index` and check the cancellation acknowledgement
because the unit may finish after the snapshot. Artisan records that
the unit's result cannot be accepted, then asks the runner to stop that unit.
Sibling units can continue, including siblings in the same worker. Requests for
unowned, superseded, or already accepted attempts return `REJECTED`.

A managed command can stop independently. When native Python shares a packed
worker's interpreter, Artisan waits for that code to return. Cleanup remains
unresolved if the code runs past the cleanup deadline.

A confirmed unit cancellation counts as a failed unit. Under `CONTINUE`, one
cancelled unit and one successful sibling give a `partial` step with the sibling's
outputs. If cleanup is `unknown`, the step fails and exposes no outputs. Each
previously accepted sibling result keeps its acceptance record. A cancelled unit
stays cancelled when it was waiting for a new worker after its first one died.

### Cancel checkpoints

Before dispatch, or after waiting for a predecessor, Artisan can confirm that a
pending attempt never started. During local creator or curator work, it must
establish both worker exit and managed command cleanup. Killing the worker alone
is insufficient.

On Linux, an independent supervisor owns native commands before they
start. Cleanup requests a graceful stop, then forces termination within a shared
bounded deadline. Registered nested commands remain covered even after their
parent worker exits. Built-in Docker additionally requires removal of the exact
owned container. Detached work and external daemons are outside the ownership
contract.

On Apple Silicon macOS, `confirmed` cancellation and `closed` ownership cover
the worker and the foreground process groups Artisan supervises. A descendant
that leaves those groups can still be running after finalization. See
[managed command limits](../how-to-guides/configuring-execution.md#keep-managed-commands-in-the-foreground)
for the ownership contract on all platforms.

Remote cancellation must target the owned call or scheduler job and establish
worker and command closure. A provider accepting the cancellation request does
not supply that proof. Uncertain cleanup remains `unknown` and cannot authorize
new result acceptance.

### Signal escalation

The manager installs signal handlers from the main thread when work begins:

| Press | Effect |
| --- | --- |
| First Ctrl+C | Requests cancellation. |
| Second Ctrl+C | Restores the signal handlers that preceded Artisan's handlers. |
| Later Ctrl+C | Uses the restored handler; Python's usual handler raises `KeyboardInterrupt`. |

Native worker processes ignore SIGINT so the orchestrator handles the request.
Handler installation is skipped outside the main thread. In notebooks, call
`pipeline.cancel()` directly. Cleanup can terminate workers before their execute
phase finishes; use recorded evidence to determine the outcome.

### Recovery and cache reuse

Cancelled steps cannot provide whole-step cache hits. Recovery can finish a
delivery whose acceptance claim was durably recorded before cancellation; a
cancelled step or cancelled unit never adopts an unclaimed late seal. For a
non-cancelled step interrupted by a controller crash, `PipelineManager.resume()`
and `artisan store abandon-step` can verify and adopt valid seals when this
process holds the OS writer lock. Already accepted independent units may
remain eligible for ordinary per-unit reuse. Unknown cleanup and diagnostic
replay do not create cache eligibility. See
[Crash recovery](storage-and-delta-lake.md#storage-crash-recovery).

---

## Cross-references

- [First Pipeline Tutorial](../tutorials/01-getting-started/01-first-pipeline.ipynb) -- See the execution flow in action
- [Pipeline Cancellation Tutorial](../tutorials/05-errors-and-control/03-pipeline-cancellation.ipynb) -- Cancel pending steps and inspect their outcomes
- [Compute Routing Tutorial](../tutorials/07-compute-backends/01-compute-routing.ipynb) -- Select worker placement and tool software
