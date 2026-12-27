# Glossary

Terms used in Artisan's public interfaces and documentation.

---

(glossary-acid)=
## ACID

Atomicity, Consistency, Isolation, Durability -- the four properties that
describe reliable database transactions. Delta Lake provides transactions for
individual tables. Artisan coordinates multi-table result visibility through
[logical commits](#glossary-logical-commit).

---

(glossary-artifact)=
## Artifact

Typed data identified by a hash of its type, canonical content, and
semantic metadata. Built-in types are `MetricArtifact`,
`ExecutionConfigArtifact`, `CSVArtifact`, `FileRefArtifact`,
`AppendableArtifact`, and `ArrayArtifact`; applications can register custom
types via [ArtifactTypeDef](#glossary-artifact-type-def). Artifacts start as
mutable drafts; [finalization](#glossary-draft-finalize) protects their durable
state. External storage locations do not affect identity. See
[artifact types](../concepts/artifacts-and-content-addressing.md#artifact-types).

---

(glossary-artisan-error)=
## ArtisanError

The base class for structured framework exceptions. It carries a stable code
and an `ArtisanErrorEnvelope` with a readable message, available context, and
recovery guidance. Failed executions can persist that envelope alongside the
error text; ordinary exceptions may have no envelope. See
[Structured failure identity](../concepts/error-handling.md#structured-failure-identity)
and [Python API](python-api.md).

---

(glossary-artifact-store)=
## ArtifactStore

The central interface for reading artifacts and provenance from Delta Lake
tables. Provides methods such as `get_artifact()` for retrieving artifacts by
content-addressed ID, with optional [hydration](#glossary-hydration) control.
Lazily initializes a `ProvenanceStore` for graph queries.

---

(glossary-artifact-type-def)=
## ArtifactTypeDef

A registry entry binding a type key, Delta table path, and `Artifact` model.
Importing the defining module validates and registers the type. Every worker
and reader that uses it must load the definition; see
[Create Artifact Types](../how-to-guides/creating-artifact-types.md).

---

(glossary-backend)=
## Step runner

An execution component that places scientific or curator workers and owns their
transport and process resources. Artisan includes `LocalRunner` (creators,
composites, and curators) and the optional `artisan.modal.ModalRunner`
(`AssignmentRunner` only: creators and composites, not curators; invokes
pre-deployed Modal `Cls` workers via `Cls.with_options()` over ephemeral Modal
v2 transfer volumes). The separate `artisan-submitit` package supplies
`SlurmRunner` and `SlurmIntraRunner`.
Providers implement software resolution and worker launch using the contracts
exported by `artisan.orchestration.runner_api`. Unit result handles and the shared
worker's ownership state distinguish result delivery from confirmed closure.

---

(glossary-batching)=
## Batching

The two-level strategy for dividing work across workers. Level 1
(`artifacts_per_unit`) controls how many artifacts go into each
[execution unit](#glossary-execution-unit). Level 2 (`units_per_worker`)
controls how many execution units are packed into one worker task. A worker
process may handle several tasks. Both are configured via [BatchStrategy](#glossary-execution-config) on the operation.

---

(glossary-cache-policy)=
## CachePolicy

Controls which usable terminal step qualifies as a cache hit on subsequent
pipeline runs. `ALL_SUCCEEDED` (default) accepts only `succeeded` attempts.
`STEP_COMPLETED` accepts `succeeded` and `partial` attempts. Failed, cancelled,
and skipped attempts never qualify.

---

(glossary-called-operation)=
## CalledOperation

A creator `OperationDefinition` or static `CompositeDefinition` paired with
fixed parameters (and optional `runner_resources` overrides for isolated or
remote callees), selected by key when you prepare and submit a step. The
running operation invokes `run_operation(selection_key=...)` under the parent
step's outer cache and persistence boundary; calls from a Process-2 prepared
command (`calls_operations = True`) travel back to the parent worker over
Unix-socket IPC (`ARTISAN_CALLBACK_*`). The parent worker routes
worker-compatible callees in-process and dispatches foreign-environment callees
to isolated local child workers or remote Modal `CallbackWorker` deployments.
Callback nesting is limited to depth 1. See
[Select calls through run configuration](../how-to-guides/writing-creator-operations.md#select-calls-through-run-configuration).

---

(glossary-cancellation-status)=
## CancellationStatus

The state of a cancellation request: `requested`, then `confirmed`, `rejected`,
or `unknown`. Confirmation requires evidence that work never started or has
stopped. After a rejected request, work may finish naturally. Unknown cleanup
fails the step.
See [cancellation](../concepts/error-handling.md#cancellation-and-uncertain-cleanup).

---

(glossary-composite)=
## Composite

A reusable static composition of creators with declared inputs and outputs.
Defined by subclassing `CompositeDefinition` and implementing `compose()`.
A composite can run directly in Python (`run_operation` or
[Executor](#glossary-executor)), as a static callee in
[CalledOperation](#glossary-called-operation), or as a tracked pipeline step
(`pipeline.run()` / `submit()`), where its children run sequentially in one
worker per unit. `CompositeDefinition` supports `runner_resources`,
`batch_strategy`, `group_by`, `independent_input_streams`, and
`shared_input_roles`. Each `ctx.call()` declares internal wiring;
`ctx.output()` chooses the outputs retained at the outer persistence and cache
boundary.

---

(glossary-compute-provider)=
## Compute provider

Infrastructure that places an Artisan worker, selected through a configured
[step runner](#glossary-backend). Local, Modal, and Slurm workers use the same
operation/composite contract. A command's declared environment selects its
software independently of placement. See
[Run Remote Workers](../how-to-guides/running-remote-workers.md).

---

(glossary-content-addressing)=
## Content addressing

Identifying data by a hash of its content rather than its storage location.
Artisan includes the artifact type and semantic metadata in that hash, so equal
bytes with different types or semantic names remain distinct. See
[Content addressing](../concepts/artifacts-and-content-addressing.md#content-addressing).

---

(glossary-creator-operation)=
## Creator operation

An [operation](#glossary-operation) subclass that runs heavy computation
(external tools, GPU work) through a three-phase lifecycle: `preprocess`,
`execute_function` or `execute_command`, and `postprocess`. Creators produce
new artifacts from inputs. They can run directly in Python (`run_operation`,
[Executor](#glossary-executor)) or in worker processes via a
[step runner](#glossary-backend), using an isolated [sandbox](#glossary-sandbox)
directory when file-based execution requires one. See
[Operations Model](../concepts/operations-model.md).

---

(glossary-curator-operation)=
## Curator operation

An [operation](#glossary-operation) subclass that ingests, routes, filters,
or merges artifacts. A [step runner](#glossary-backend) places the curator
worker, which calls `execute_curator()` without the creator's three-phase
working directories. See
[Operations Model](../concepts/operations-model.md).

---

(glossary-definition)=
## Definition

A reusable operation or composite class, derived from `OperationDefinition` or
`CompositeDefinition`. It declares inputs, outputs, parameters, and behavior.
Submitting a definition to a pipeline creates a [step](#glossary-step).

---

(glossary-delta-lake)=
## Delta Lake

An open-source storage layer that brings ACID transactions to Parquet files.
Artisan uses Delta Lake as its backing store for all artifacts, provenance, and
execution records. It provides transactional writes, time travel, and partition
pruning without requiring an external database server.

---

(glossary-draft-finalize)=
## Draft/finalize

The artifact lifecycle. `Subclass.draft()` creates a mutable artifact with
`artifact_id=None`. `finalize()` validates it, assigns its ID, protects durable
fields, and snapshots them to detect later nested changes. Artisan finalizes
returned drafts before commitment.

---

(glossary-environment)=
## Environment

A software declaration backed by a locked Pixi project. An operation declares
its command software; a runner declares its worker software. The runner prepares
the required installation or image before execution. See
[Prepare Execute Environments](../how-to-guides/execute-environments.md).

---

(glossary-execution-config)=
## BatchStrategy

Per-operation or per-composite configuration controlling how work is divided
and distributed. Fields include `artifacts_per_unit`, `units_per_worker`,
`max_workers`, and `estimated_seconds` (available to runners as a scheduling
hint). Set as the `batch_strategy` attribute on an
[OperationDefinition](#glossary-operation-definition) or
[CompositeDefinition](#glossary-composite).

---

(glossary-execution-context)=
## ExecutionContext

A frozen dataclass used in store-bound curator execution and replay capture,
carrying execution identities, worker and step details, a store reference, and
staging location. Store-blind creator and composite workers use
`AssignmentDispatch` and `WorkerExecutionContext` instead.

---

(glossary-execution-record)=
## Execution record

A stored record of one execution attempt, with a deterministic cache key
(`execution_spec_id`) and a unique attempt ID (`execution_run_id`). See
[Dual identity for executions](../concepts/provenance-system.md#dual-identity-for-executions).

---

(glossary-execution-unit)=
## Execution unit

One independently admitted invocation of an operation or composite. It binds
the compiled recipe, exact inputs, selected software, and attempt identity.
`batch_strategy.artifacts_per_unit` controls scientific partitioning;
`units_per_worker` packs compatible units sequentially without combining their
persistence or cache boundaries.

---

(glossary-executor)=
## Executor

A context manager for sequential local creator and composite calls. It keeps
temporary files available between calls and removes them after confirmed closure
unless preservation was requested. It neither accesses a store nor prepares
software. See [direct operation calls](../how-to-guides/writing-creator-operations.md#call-operation-directly).

---

(glossary-failure-policy)=
## FailurePolicy

Controls how the framework handles individual execution failures within a step.
`CONTINUE` (default) logs scientific failures and commits successful units,
reporting failure counts in [StepResult](#glossary-step-result) and producing a
`partial` step when both successes and scientific failures occur. On a closed
unit infrastructure failure (`AssignmentInfrastructureError`), `CONTINUE` halts
new dispatches and marks remaining same-pack and queued units failed while
letting healthy active sibling packs drain and commit for audit and cache
reuse, then publishes the step as `failed`. `FAIL_FAST` stops and cancels active
sibling work on an observed unit failure or infrastructure error and returns a
`failed` step result with no downstream outputs; any previously accepted sibling
results remain available for inspection.

---

(glossary-group-by-strategy)=
## GroupByStrategy

The strategy for pairing input [roles](#glossary-role) before dispatch, set via
`group_by` on an [OperationDefinition](#glossary-operation-definition) or
[CompositeDefinition](#glossary-composite): `ZIP`, `LINEAGE`, `CROSS_PRODUCT`,
or `NAME`. See [Pairing strategies](../concepts/operations-model.md#pairing-strategies)
for matching rules, unmatched or misplaced inputs, and ambiguity handling.

---

(glossary-hydration)=
## Hydration

The process of loading an artifact's content or external content descriptors
from storage. `hydrate=True` (default) loads embedded bytes for content-bearing
artifacts. For file references, it loads metadata and a verified `path`, streaming
the file for integrity checks without caching all its bytes. `hydrate=False`
delivers only the artifact ID and type, which is sufficient for passthrough
operations like Filter and Merge that route artifacts without consuming content.
Orchestration still reads and verifies inputs before cache lookup or dispatch;
ID-only delivery is not a guarantee that pipeline preparation avoids content I/O.
See [Hydration](../concepts/artifacts-and-content-addressing.md#hydration-controlling-what-gets-loaded).

---

(glossary-input-spec)=
## InputSpec

An input role's artifact type, required status, delivery settings, and optional
fixed artifact defaults, declared in an operation's `inputs` mapping. See
[Input specs](../concepts/operations-model.md#input-specs).

---

(glossary-lineage-mapping)=
## LineageMapping

An exact parent relationship declared in `ArtifactResult.lineage`. It identifies
an output by role and index, and its parent by input ID or sibling-output index.
For repeated input IDs, the input position and invocation identify the occurrence.
See [Explicit lineage](../concepts/provenance-system.md#explicit-lineage).

---

(glossary-logical-commit)=
## Logical commit

An immutable plan that coordinates a batch of effects across Delta tables.
A creator unit can have its own completed commit while sibling units are still
running. A separate terminal plan records the step outcome and its selected
results. Each physical table write is atomic.
The writer verifies the effects before recording completion, and supported
Artisan readers use that record for visibility. Raw Delta reads can include
incomplete writes. See [Commit ordering](../concepts/storage-and-delta-lake.md#commit-ordering).

---

(glossary-nfs)=
## NFS

Network File System, a distributed filesystem protocol common on HPC clusters.
Artisan flushes local staging payloads before publishing an execution seal.
Before accepting a result, the controller checks the seal and its complete
inventory. See
[NFS consistency](../concepts/storage-and-delta-lake.md#nfs-consistency).

---

(glossary-operation)=
## Operation

A Python class that consumes artifacts and produces artifacts. Operations
declare typed input and output specifications and are either
[creators](#glossary-creator-operation) (heavy computation with a three-phase
lifecycle) or [curators](#glossary-curator-operation) (lightweight routing).
See [Operations Model](../concepts/operations-model.md).

---

(glossary-operation-definition)=
## OperationDefinition

The Pydantic base class for Artisan operations. Subclasses declare
`inputs`, `outputs`, `name`, and lifecycle methods. The framework validates
subclass declarations at class definition time (role enums, lineage
configuration, method implementations) and registers the operation by name.

---

(glossary-output-reference)=
## OutputReference

A reference to the output role of an exact step attempt in one store. Use
`step_result.output("role")` or `step_future.output("role")` to wire steps
together. The framework resolves the accepted artifacts during downstream
input preparation.

---

(glossary-output-spec)=
## OutputSpec

An output role's artifact type and parent-role contract (`derives_from`),
declared in an operation's `outputs` mapping. The operation supplies exact
parents at runtime. See [Output specs](../concepts/operations-model.md#output-specs).

---

(glossary-parquet)=
## Parquet

A columnar file format optimized for analytical queries. Delta Lake tables are
composed of Parquet files. Artisan stages worker results as Parquet files before
including them in a [logical commit](#glossary-logical-commit).

---

(glossary-pipeline)=
## Pipeline

A directed acyclic graph (DAG) of [steps](#glossary-step) managed by
[PipelineManager](#glossary-pipeline-manager). Steps are added by calling
`pipeline.run()` (waits for completion) or `pipeline.submit()` (returns a
completion handle after capturing parameters and input references) and wired
through [output references](#glossary-output-reference). The current manager
executes steps serially and can parallelize worker batches within a creator step.
Prepare required software explicitly through the runner before submission; see
[Prepare Execute Environments](../how-to-guides/execute-environments.md).

---

(glossary-pipeline-manager)=
## PipelineManager

The interface for submitting operations and composites, connecting their
outputs, and managing a run. `PipelineConfig` supplies its storage roots and
execution defaults. See [Build a Pipeline](../how-to-guides/building-a-pipeline.md).

---

(glossary-provenance)=
## Provenance

The record of where data came from and how it was produced. Artisan maintains
dual provenance: *execution provenance* (execution records and their input/output
`ExecutionEdge` relationships) and *artifact provenance* (which specific input
produced which specific output, stored as `ArtifactProvenanceEdge` records).
See [Provenance System](../concepts/provenance-system.md).

---

(glossary-resource-config)=
## RunnerResources

Hardware requirements for a step runner, including CPUs, memory, GPUs, and time
limit. A scheduler runner translates them into an allocation. The local runner
uses GPU requests to assign devices and constrain concurrency, and applies the
time limit to each creator unit; it does not reserve CPU or memory.
See [resource placement](../how-to-guides/configuring-execution.md#allocate-resources-at-the-right-layer).

---

(glossary-role)=
## Role

A named port on an operation's input or output interface. Each role maps to an
[InputSpec](#glossary-input-spec) or [OutputSpec](#glossary-output-spec) and
carries artifacts of a declared type. Roles are the unit of wiring between
steps: `step_result.output("data")` creates an
[OutputReference](#glossary-output-reference) for the `"data"` role. Operations
define a matching `InputRole` or `OutputRole` `StrEnum` for each nonempty
static role mapping.

---

(glossary-sandbox)=
## Sandbox

A separate directory tree created for each
[creator operation](#glossary-creator-operation) execution. Contains three
phase subdirectories (`preprocess/`, `execute/`, and `postprocess/`),
`materialized_inputs/` for materialized input files, `files_outputs/` for
retained external output files, and `tool_output.log` for captured tool
stdout and stderr. This organizes files; it is not a security boundary.
`preserve_working=True` retains working directories for inspection. Interrupted
work may also leave directories behind; see
[debugging executions](../how-to-guides/debugging-executions.md).

---

(glossary-staging)=
## Staging

The area where workers write result files and seal an inventory for the
controller to verify. The controller commits each accepted creator unit and,
once the unit outcomes are known, publishes the step's output selection. See
[logical commit](#glossary-logical-commit).

---

(glossary-stem-matching)=
## Stem matching

Matching output filenames to candidate names and artifact IDs with
`artisan.operations.lineage.match_outputs_to_inputs_by_stem`. An operation may
call it to choose parents; executors never do. See
[Optional filename matching](../concepts/provenance-system.md#optional-filename-matching).

---

(glossary-step)=
## Step

A submitted operation or composite within a [pipeline](#glossary-pipeline).
Each step has a sequential step number, a definition, and inputs, and produces a
[StepResult](#glossary-step-result) on completion. `pipeline.run()` waits for
completion; `pipeline.submit()` returns a completion handle without waiting for
the step to finish.

---

(glossary-step-disposition)=
## StepDisposition

How a usable `StepResult` was obtained: `executed` or `cache_hit`. Only
`succeeded` and `partial` results carry a disposition.

---

(glossary-step-future)=
## StepFuture

A completion handle returned by `pipeline.submit()` after capturing parameters
and input references. Pending dependencies from the same manager are waited on
during execution. References from other runs in the same store must already be
terminal with resolved worker ownership. Provides `output()` to create a
downstream reference without waiting, `result()` for blocking retrieval, and a
`status` property containing the latest durably persisted
[StepStatus](#glossary-step-status).

---

(glossary-step-result)=
## StepResult

The terminal object returned by `pipeline.run()`. Its `status` is authoritative;
it also contains a disposition for usable output, item counts, duration, one
diagnostic `error`, optional cancellation acknowledgement, and output
[roles](#glossary-role). Output roles are exposed only for `succeeded` and
`partial` results. Call `step_result.output("role")` to create an
[OutputReference](#glossary-output-reference) for downstream wiring.

---

(glossary-step-status)=
## StepStatus

The authoritative state of one step attempt: `pending`, `running`, `succeeded`,
`partial`, `failed`, `cancelled`, or `skipped`. An attempt starts `pending`, may
become `running`, and ends in exactly one terminal state. Terminal states never
transition again.

---

(glossary-tool-spec)=
## ToolSpec

Declares the external binary or script that a
[creator operation](#glossary-creator-operation) invokes. Specifies `executable`
(path or name resolved via PATH), optional `interpreter` prefix (e.g.
`"python"`), and optional `subcommand`. Set as the `tool` attribute on an
operation. `None` for pure-Python operations.

---

(glossary-worker-config)=
## WorkerConfig

An internal configuration model used by curator execution and replay capture
for storage access, scratch paths, cleanup preferences, and worker metadata.
Store-blind creator and composite workers use `AssignmentDispatch` and
`WorkerExecutionContext` instead. Software dependencies belong to
[Environment](#glossary-environment) declarations.

---

## See also

- [Positioning and Design Approach](positioning.md) -- design tradeoffs,
  execution boundaries, and current limits
- [Python API](python-api.md) -- public entry points, source definitions, and docstrings
- [Architecture Overview](../concepts/architecture-overview.md) -- design
  rationale for the framework's key abstractions
- [Operations Model](../concepts/operations-model.md) -- how creators and
  curators work
- [Provenance System](../concepts/provenance-system.md) -- how lineage and
  execution provenance are tracked
