# Operations Model

An operation declares its inputs, outputs, configuration, and lineage rules,
then implements the work. It keeps a tool's input preparation, computation, and
output handling in one reusable integration.

A creator operation runs through the same lifecycle at three levels of overhead:

- **Directly in Python** with [`run_operation`](../how-to-guides/writing-creator-operations.md#call-operation-directly)
  or `Executor`, returning finalized outputs and validated lineage in memory
  without opening a store.
- **Inside a bounded composition** via a static [`CompositeDefinition`](composites-and-composition.md)
  (sharing one worker, cache, and persistence boundary) or a configured
  [`CalledOperation`](../how-to-guides/writing-creator-operations.md#select-calls-through-run-configuration)
  loop targeting creator operations or static `CompositeDefinition`s (depth-1
  nesting only). Configured calls share the outer cache and persistence
  boundary; worker-compatible callees run in-process, while foreign-environment
  callees run in isolated local child workers or remote Modal `CallbackWorker`
  deployments with their own `runner_resources`.
- **As a tracked pipeline step** via `PipelineManager`, adding input admission,
  caching, batching, remote dispatch, and Delta Lake commits.

---

## Two kinds of work

**Creators** wrap computation such as external tools, ML inference, and file
transforms. **Curators** filter, merge, or ingest artifacts using metadata
queries. They use different lifecycles and input delivery:

| Aspect | Creator | Curator |
|--------|---------|---------|
| Purpose | Heavy computation, file I/O | Metadata coordination |
| Lifecycle | `preprocess` → `execute_function` / `execute_command` → `postprocess` | `execute_curator` |
| Sandboxing | Isolated directories per phase | Isolated process without creator phase directories |
| Input delivery | Artifact models, optionally hydrated and materialized | DataFrames of artifact IDs |
| Where it runs | Direct Python (`run_operation`/`Executor`), composites/`CalledOperation`, or pipeline workers | Top-level pipeline workers, with a read-only view of the store |
| Worker dispatch | Built-in `LocalRunner`, optional `ModalRunner`, or external `AssignmentRunner` provider | Built-in `LocalRunner` or an external provider whose workers can read the store |
| Return type | `ArtifactResult` (from postprocess) | `ArtifactResult`, `ArtifactStreamResult`, or `PassthroughResult` |

The framework detects the type from its methods. If your class overrides
`execute_curator()`, it is a curator. A concrete class must override exactly one
execute method. Its module must be imported before the operation can be used.

---

## The creator lifecycle

Creator operations follow three phases, each with a single responsibility:

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   PREPROCESS    │ ──▶ │     EXECUTE     │ ──▶ │   POSTPROCESS   │
│  Adapt inputs   │     │  Run the work   │     │  Build outputs  │
└─────────────────┘     └─────────────────┘     └─────────────────┘
      ▲                                                │
      │                                                ▼
  Artifacts in                                 Files + return value
  → plain dict out                             → ArtifactResult
```

### Preprocess: adapt

Preprocess translates framework-managed artifacts into whatever format the
computation expects. Extract file paths from materialized artifacts, parse JSON
content, or generate configuration files, then return a `dict[str, Any]`.
Wrap per-artifact values in `PerArtifact` so execution receives the appropriate
slice. Ordinary lists are shared unchanged across execute calls. This separation
lets you test input adaptation without running the computation.

### Execute: compute

`execute_function` receives a frozen `ExecuteInput` containing the prepared
inputs and, when available, a working directory. It can write output files
or return values for postprocess. Artisan collects those return values in
`PostprocessInput.memory_outputs` even when there is one execute call. See
[Implement postprocess](../how-to-guides/writing-creator-operations.md#implement-postprocess).

Operations that invoke a command implement `execute_command`, returning an argv
for a managed subprocess. Both function and command operations run directly in
Python (`run_operation` or `Executor`), inside compositions, or in local and
remote pipeline workers. In direct calls, native Python operations run in the
calling process without opening a store, while command operations still spawn a
managed subprocess per invocation in their prepared tool environment. See
[Command operations and tool environments](#command-operations-and-tool-environments).

You can also call `execute_function` directly with an `ExecuteInput` in a unit
test to exercise only the computation, use `run_operation` or `Executor` to run
the full preprocess-execute-postprocess lifecycle and lineage validation in
memory, or run a pipeline step to test dispatch and persistence.

### Postprocess: construct

Postprocess builds typed draft artifacts from collected execute files and
native Python return values. Set each artifact's human-readable `original_name`
and declare its exact parents in `ArtifactResult.lineage`. Parent selection uses
the explicit lineage declaration.

### Generative creators

Creators with no inputs (empty `inputs` dict) need no `preprocess` override.
The framework still calls the default method, which returns an empty dict.
Such creators can implement `execute_function` and `postprocess`. Their outputs
declare `derives_from={"inputs": []}` to signal that the produced
artifacts have no parents.

### Why this design matters

(creator-operations-are-pure-computation)=
You can test each phase independently and inspect its files in the matching
`preprocess/`, `execute/`, or `postprocess/` directory. External tools work with
ordinary files; preprocess and postprocess handle their integration with
artifacts and lineage.

Creator code can read files and start processes. Use a managed command when
Artisan needs to cancel the process, and account for external inputs when
deciding whether the operation is [cacheable](#cacheability).

(command-operations-and-tool-environments)=
### Command operations and tool environments

A **function op** runs `execute_function` in the lifecycle worker. A **command
op** declares a `tool` and returns an argv from `execute_command`. Artisan runs
that command in its prepared environment inside the selected worker's host or
container. `Environment.from_pixi(...)` supplies software independently of the
runner that places the worker.

An operation with `run_function_as_command=True` runs its Python body in a managed
subprocess in the selected environment. Artisan supplies the command
(`artisan op run <module:Qualname>`). Use prepared file inputs and collect
output files in postprocess.

See [Writing Creator Operations — Python body as a
command](../how-to-guides/writing-creator-operations.md#run-function-as-command) and
[Op Container Images](../how-to-guides/op-container-images.md) for the
preparation mechanics.

---

## The curator lifecycle

Curators implement a single `execute_curator` method. It receives a DataFrame
of artifact IDs for each input role and can read content from the store.
Curators return new artifacts as a
collection (`ArtifactResult`) or stream (`ArtifactStreamResult`), or route
existing artifact IDs (`PassthroughResult`).

They run in a provider-placed worker with a read-only view of the store, without the
creator's sandbox phases or input materialization. They remain top-level
pipeline operations; creator composites do not invoke curators.

### Three result shapes

**`ArtifactResult`** creates new draft artifacts. The curator hydrates input
data from storage, constructs new artifacts, and returns them keyed by output
role. Use this when constructing outputs requires the complete collection or
when one output's lineage references a sibling output.

**`ArtifactStreamResult`** emits one draft at a time. File ingestion uses this
pattern: the framework stages each converted file before requesting the next.
All emissions belong to one execution, and none are accepted if production or
staging fails. Streams support static roles and explicit input parents; see
[streamed curator results](../how-to-guides/writing-curator-operations.md#artifactstreamresult-emit-one-draft-at-a-time).

**`PassthroughResult`** forwards existing artifact IDs without creating artifacts.
Filter and Merge use this pattern to select which artifacts continue. The output keeps
the order and the repeats of the returned IDs.

A curator that reads only its inputs is reused like a creator. One that searches the
store always runs, as Filter does. See
[when a curator is reused](../how-to-guides/writing-curator-operations.md#when-a-curator-is-reused).

### Explicit lineage in ArtifactResult

Every `ArtifactResult` needs a `lineage` entry for each emitted artifact role.
Derived outputs name exact input occurrences, sibling-output indices, or both.
Use an empty lineage list for a role that emits only roots. Build declarations
manually or with `add_artifact`. The
[provenance system](provenance-system.md#explicit-lineage) defines the contract
and joint parent groups.

### Abstract curator bases

Curators can define abstract base classes by leaving `name` empty. The abstract
base implements `execute_curator` with shared logic, and concrete subclasses
set `name`, `outputs` (with an optional `OutputRole` enum), and a conversion
method. The IngestFiles
base class uses this pattern: it handles hydration and iteration over file
references, while subclasses like IngestCSV implement only the
`convert_file()` method that produces the target artifact type.

---

## Declaring inputs and outputs

The `inputs` and `outputs` dictionaries declare types, delivery settings, and
lineage requirements. Artisan validates calls and results against them.

### Input specs

Each entry in `inputs` maps a role name to an `InputSpec` that controls what
type of artifact the role accepts, whether the artifact is materialized to disk
or delivered in memory, and how much data is loaded from storage.

**Materialization** writes content to a file for tools that read from disk.
In-memory operations can receive content bytes instead. **Hydration** selects
full content or ID-only delivery. Orchestration still verifies stored input
content before cache lookup or dispatch; see
[Hydration](artifacts-and-content-addressing.md#hydration-controlling-what-gets-loaded).

See [Writing Creator Operations](../how-to-guides/writing-creator-operations.md)
for usage and [Python API](../reference/python-api.md) for the spec definitions.
To supply a stable reference or sample dataset when a caller omits a role, use
an [artifact default](../how-to-guides/writing-creator-operations.md#fixed-artifact-defaults).

Config inputs can opt into `resolve_references=True` with `materialize=False`
and hydration enabled. Preprocess and postprocess then access direct
dependencies through `inputs.referenced_artifacts(config)`. The operation
prepares any files needed for portable execution and still declares lineage
explicitly. See [Read typed config dependencies](../how-to-guides/writing-creator-operations.md#read-typed-config-dependencies).

### Output specs

Each entry in `outputs` maps a role name to an `OutputSpec` that declares the
artifact type produced, whether the output is required, and which roles must
and may supply parents when the operation emits new drafts.

The `derives_from` field constrains the roles that may supply parents. The
operation selects the exact artifacts:

- `{"inputs": ["data"]}` — output derives from the named input role
- `{"outputs": ["processed"]}` — output derives from another output role
  (output-to-output lineage, e.g., a metric derived from a data artifact that the
  same operation produced)
- `{"inputs": ["reference"], "outputs": ["processed"]}` — output jointly
  depends on an input reference and a co-produced output
- `{"inputs": []}` — generative output with no parents

Creator operations must set `derives_from` on every output. Curator outputs
returning new drafts follow the same lineage contract. Passthrough and composite
outputs use `derives_from=None`. A composite projects lineage from its children.
An empty dict `{}` and output-role dependency cycles are rejected. Each listed
role is allowed for every derived occurrence and is required unless its name
appears in `optional_parent_roles`. Input and output namespaces are checked
separately. If a name appears in both namespaces, listing it in
`optional_parent_roles` makes it optional in both. Supplied parents still require
exact references. Reference-only inputs stay outside ancestry unless explicitly
included.

### Role enums

Operations with inputs may define an optional `InputRole(StrEnum)` inner class
whose values match the `inputs` dict keys. Operations with outputs may define an
optional `OutputRole(StrEnum)` inner class whose values match the `outputs` dict
keys.

When declared, mismatched enum values and dict keys raise `TypeError` at class
definition time. Use `MyOp.InputRole.DATASET` to reference a role with IDE
autocomplete.

---

## Validation at class definition time

When you define an `OperationDefinition` subclass, the framework validates
several rules before any instance is created. Classes with an empty `name` are
treated as abstract and skip validation entirely — this is how you create
intermediate base classes.

For concrete classes (non-empty `name`):

- Exactly one of `execute_function()`, `execute_command()`, or
  `execute_curator()` must be overridden (command ops also need a `tool`
  ToolSpec); overriding more than one raises `TypeError`
- Creator outputs must have explicit `derives_from` (not `None`)
- Creator operations with inputs must implement `preprocess()`
- If declared, `OutputRole` enum values must match `outputs` keys
- If declared, `InputRole` enum values must match `inputs` keys (when inputs exist)
- Algorithm configuration must use a matched nested `Params` model and `params`
  field; operations without algorithm parameters omit both

Violations raise `TypeError` when the module is imported, before work can run.

### The operation registry

Every concrete operation (non-empty `name`) is automatically registered in a
global registry at class definition time. The registry maps operation names to
their classes, enabling lookup by name via `OperationDefinition.get("name")`.
Operation names must be unique across the applications loaded into a process.

To make an application package's operations discoverable without slowing down
worker startup, declare `__artisan_operations__` on the application package as
a sequence of dotted module paths within that package. `bootstrap_applications()` (used by pipelines, workers, replay, and
store-backed readers) imports only the authorized root modules to register
artifact types, while `discover()` (used by `artisan op list` and
`artisan op describe`) expands `__artisan_operations__` and imports each
declared operation module individually.

Trusted application loading rejects registration conflicts or failed imports
before execution. If an application import fails during discovery, Artisan
discards its pending registrations. Correct the import failure and restart the
interpreter before retrying startup. Use the same application modules for
workers, inspection, repair, and replay. See
[application loading](../how-to-guides/configuring-execution.md#load-application-definitions-in-every-process)
and [Make the operation discoverable](../how-to-guides/writing-creator-operations.md#make-the-operation-discoverable).

---

## Configuration

Operations use two distinct configuration patterns: infrastructure
configuration through built-in fields, and algorithm configuration through a
nested `Params` class.

(cacheability)=
### Cacheability

An operation's `cacheable` class declaration says whether its declared inputs
and configuration are sufficient to reuse an earlier execution. It defaults to
`True`. Operations such as `IngestPipelineStep` read mutable external state and
set it to `False`, so each invocation observes that state again.

A false declaration bypasses both whole-step and execution cache lookups,
regardless of the step's cache policy or an explicit `skip_cache=False`. It
is a class contract, absent from instance configuration, parameter schemas,
and computational identity. Repeated executions can still produce identical
artifact IDs and use the store's ordinary artifact deduplication. Increment the
operation's `version` when changed code or dependencies can change its results
for the same inputs and configuration.

### Infrastructure fields

Built-in fields control how the framework runs the operation:

- **`runner_resources`** — portable hardware requirements for the step runner:
  CPU count, memory, GPUs, time limit, plus an `extra` dict for provider-specific
  settings such as a scheduler partition
- **`batch_strategy`** — batching and scheduling: artifacts per unit, units per
  worker, max workers, estimated seconds per unit
- **`tool`** — external executable specification: path, interpreter, subcommand
- **`environment`** — the locked Pixi project defining a command's software

Override `runner_resources` and `batch_strategy` per step to adapt the
operation's defaults to the available infrastructure.
The configured step runner chooses worker placement and the tool launcher.
Preprocess, postprocess, and native Python execution use the worker's environment.

### Algorithm parameters

Operations that need algorithm-specific configuration define a nested
`Params(BaseModel)` class as a Pydantic model, then declare a `params` instance
field annotated with that exact model. This contract separates domain
parameters (scale factor, noise amplitude, random seed) from infrastructure
concerns (CPUs, time limit, batch size), and gives each parameter its own type,
validation, documentation, and optional default.

The framework validates this pair at class definition time and inspects it for
parameter schemas, validation, serialization, and hashing. `params` may be
required or have a default instance of the exact nested model. Parameterless
operations omit both members. Subclasses may inherit the pair unchanged or
redefine both members together; redefining only one is invalid. Flat per-run
configuration fields are rejected.

See [Writing Creator Operations](../how-to-guides/writing-creator-operations.md)
for authoring examples.

---

## Multi-input operations

Operations with multiple input roles can **pair** artifacts across roles before
delivery.

### Pairing strategies

The `group_by` field controls how inputs from different roles are matched
(overridable per step via `pipeline.run(..., group_by=...)`):

| Strategy | Behavior | When to use |
|----------|----------|-------------|
| `ANCESTOR_DESCENDANT` | Pairs a candidate with its nearest target ancestor along directed provenance edges | An artifact paired with a result derived from it |
| `COMMON_ANCESTOR` | Pairs `k >= 2` parallel branches descending from mutual maximal shared ancestors (`1:1` and `1:N`) | Parallel branch outputs derived from the same upstream artifacts (diamond topologies) |
| `ZIP` or `None` | Aligns equal-length roles by position, and fails if recorded ancestry shows a wrong pair | Inputs in a known, consistent order |
| `CROSS_PRODUCT` | Every combination of inputs across roles | When every input should be combined with every other |
| `NAME` | Pairs inputs whose `original_name` stems match exactly | Independently-ingested streams that share a filename convention but no ancestry |

Pairing happens between the resolve and batch phases in the orchestrator. The
`grouped()` method on `PreprocessInput` iterates positionally aligned roles.
When your operation also declares [shared input roles](../how-to-guides/writing-creator-operations.md#share-one-selected-input-across-batches)
(`shared_input_roles`), iterate the paired roles explicitly and read the shared
artifact separately.

`ZIP` keeps the order it is given unless recorded ancestry contradicts it. The
step fails when two items of different pairs are more closely related to each
other than each is to its own partner: they share every ancestor that the partner
shares, and at least one more. This finds streams that a curator such as `Filter`
reordered, and streams that lost different items. Ties and unrelated
streams keep the given order, and so do inputs passed as registered artifact IDs.
In a refinement loop, items made from the same round's design can be paired in
order across all rounds, although each round descends from the one before. The
check cannot find a wrong pair when the right partners of both items are missing,
for example after two filters drop neighboring items. It covers the inputs of a
pipeline step, not pairing between calls inside a composite or in a direct call. See
[Fix misplaced pairs](../how-to-guides/building-a-pipeline.md#fix-misplaced-pairs).

When two non-shared roles are supplied, `ANCESTOR_DESCENDANT` requires both
roles to be backed by accepted upstream outputs. Artisan derives
ancestor-descendant direction from the verified provenance DAG (raising
`RuntimeError` if the two roles have bidirectional ancestry) and walks backward
from each descendant candidate to its nearest target ancestor. When only one
non-shared role is supplied (for example, when an optional second role is
omitted), `ANCESTOR_DESCENDANT` passes that role through without ancestry
pairing. Supplying more than two non-shared roles raises `ValueError`. For
`root → transformed → metric`, if `root` and `transformed` are both targets,
`transformed` is the nearer match. An unmatched candidate is dropped with a
warning, and the step fails if no candidate matches (recommending
`COMMON_ANCESTOR` when parallel branches share ancestors). Equally near targets
raise an ambiguity error.

When two or more non-shared roles are supplied, `COMMON_ANCESTOR` pairs
parallel branches backed by accepted upstream outputs using group-wide mutual
maximal shared-ancestry dominance over the verified provenance DAG. Matching
follows set-inclusion dominance rather than hop counts, so asymmetric branch
depths and closer shared global inputs (such as reference templates or weights)
do not override a finer shared ancestor, and `Filter` or `Merge` passthroughs
are transparent. It supports `1:1` and `1:N` fan-out per common ancestor
(including hierarchical `k >= 3` diamonds) while raising `ValueError` on `N:M`
fan-out, incomparable multi-ancestor ambiguity, or any directed or
bidirectional parent-child ancestry between roles (use `ANCESTOR_DESCENDANT`
for directed parent-child streams, or `ZIP` for same-round iterative loops).
When at least one tuple matches, unmatched items on either branch are dropped
with a warning rather than cross-paired through a coarser shared root; the step
fails if zero complete tuples match. Note a topological boundary: if zero true
pairs survive under a shared root and only `1:1` or `1:N` orphans remain (for
example, branch A keeps only `d1 -> x1` and branch B keeps only `d2 -> y2`
under the same `seed`), the surviving graph is identical to a multi-hop diamond
and pairs at `seed`; whenever at least two orphans survive on both sides, `N:M`
fails loudly, and whenever at least one true pair survives alongside orphans,
every orphan is dropped cleanly. When only one non-shared role is supplied,
`COMMON_ANCESTOR` passes that role through unchanged.

When multiple non-shared roles are supplied, `NAME` strips all extensions before
matching (`sample_001.csv` and `sample_001.json` both reduce to `sample_001`),
pairs stems shared by all roles in sorted order, and raises `ValueError` on
duplicate stems within a role or when the roles share no stem. When only one
non-shared role is supplied, `NAME` passes that role through unchanged.

### Behavioral flags

`ClassVar` flags control runtime input roles, stream alignment, shared inputs,
and configured callbacks:

**`runtime_defined_inputs`** lets callers choose a curator's input roles at
submission. For example, Merge accepts a variable number of streams. Inputs
can be provided as a list (all artifacts flattened into a single
`_merged_streams` role) or as a dict with explicit role names.

**`independent_input_streams`** — when `True`, input roles can have different
numbers of artifacts instead of requiring equal-length roles for 1:1 pairing.
It cannot be combined with `group_by`, and on creators it requires a native
whole-stream operation (`per_artifact_dispatch = False`). Both
`OperationDefinition` and `CompositeDefinition` support this flag.

**`shared_input_roles`** — a tuple of required singleton input role names
attached once to every bounded invocation outside pairing and ancestry matching.
Both `OperationDefinition` and `CompositeDefinition` support this flag.

**`calls_operations`** — when `True` on a command creator (including
`run_function_as_command`), enables configured `CalledOperation` callbacks from
the prepared command subprocess over Unix-socket IPC (`ARTISAN_CALLBACK_*`).
Callees cannot declare `calls_operations = True`.

---

## Operations in the bigger picture

Creators adapt inputs, compute, and construct outputs. They run directly in
Python (`run_operation` or `Executor`) with no store, inside bounded
compositions (`CompositeDefinition` or `CalledOperation`) under one persistence
boundary, or as tracked pipeline steps (`PipelineManager`). Curators run as
top-level pipeline steps with an admitted store view for collection queries.

In direct calls, Artisan runs the creator lifecycle, finalizes artifacts, and
validates declared lineage in memory. In tracked pipelines, the framework also
owns input admission, cache selection, worker dispatch, and Delta Lake commits,
while pipeline code chooses runner instances and per-step overrides.

---

## Cross-references

- [Writing Creator Operations](../how-to-guides/writing-creator-operations.md)
  — Step-by-step guide to implementing a creator operation
- [Writing Curator Operations](../how-to-guides/writing-curator-operations.md)
  — Step-by-step guide to implementing a curator operation
- [Writing an Operation Tutorial](../tutorials/09-writing-operations/01-writing-an-operation.ipynb)
  — Hands-on walkthrough of building an operation from scratch
- [First Pipeline Tutorial](../tutorials/01-getting-started/01-first-pipeline.ipynb)
  — See operations in action in a complete pipeline
- [Execution Flow](execution-flow.md) — How operations execute within the
  dispatch-execute-commit pipeline
- [Provenance System](provenance-system.md) — How declarations constrain
  lineage tracking
- [Shared definitions and reusable methods](design-principles.md#shared-definitions-and-reusable-methods)
  — Why an integration can serve several studies
