# Storage and Delta Lake

Artisan stores artifact content, provenance, and execution history in Delta
Lake tables. Workers stage isolated outputs; the orchestrator commits them and
records when the complete result is safe to read.

---

## The store format is explicit

Every Artisan store contains `_artisan/store.json` with the exact manifest:

```json
{"format":"artisan.store","version":5}
```

The Artisan store records output occurrences, their lineage and associations,
explicit input snapshots, and acceptance decisions. Content-addressed artifacts
can deduplicate while distinct output occurrences keep their original identities.
The built-in CSV type uses `artifacts/csvs`. `FileRefArtifact` metadata uses
`artifacts/file_refs`. Managed copies of file payloads live under `files_root`.

Initialization claims an empty root and creates every required table. An explicit
full store open validates the manifest and all registered physical schemas.
Run history and status queries validate the manifest and the tables they need
to verify the current lifecycle and control evidence. These reads raise an
integrity error if a required table is missing. The table of an artifact type
counts as missing only when the artifact index lists artifacts of that type.

Missing or incompatible `_artisan/store.json` manifests, unsupported store
versions, unlabeled nonempty roots, and read-only inspection bundles raise
`IncompatibleStoreError` without modifying files on disk. There is no automatic
migration or manifest-edit upgrade; start a new Artisan store root rather than
editing `_artisan/store.json`.

---

## Why Delta Lake

Delta Lake stores columnar Parquet files with a transaction log, allowing local
pipelines to persist queryable results without running a database service.
Embedded artifact content lives in table rows; large external bytes stay at
verified locations recorded separately.

Results refer to exact versions of these tables. Delta Lake normally deletes
transaction log entries once they are 30 days old, which would make those versions
unreadable, so Artisan creates every table with the property
`delta.enableExpiredLogCleanup=false`. A store therefore opens and accepts work at
any later date without maintenance. Tables without this property are rejected.

Each table write is atomic. A pipeline result spans several tables, so Artisan
adds a logical commit and completion checks to coordinate their visibility.
Delta Lake's per-table transactions alone do not make the whole step atomic.

Artifact origin is recorded independently of current-run membership. A read may
need content produced by several earlier steps, including accepted cache
sources. See [Reading pipeline results](#reading-pipeline-results).

---

## Table architecture

The store separates artifact content, provenance, and orchestration history:

```
delta_root/
├── _artisan/
│   ├── store.json              Store format and version manifest
│   ├── writer.lock             Locked by the process that writes to the store
│   ├── ownership-resolutions/  Immutable operator confirmations for unknown cancellation states
│   ├── step-errors/            Immutable step-level infrastructure failures
│   ├── diagnostics/            Non-authoritative delivery, progress, dispatch, and abandonment diagnostics
│   ├── ...                     Immutable admissions, seals, and commit plans
│   └── worker_logs/            Provider logs keyed by execution run ID
├── artifacts/              Content and metadata for every artifact
│   ├── index/              Type and origin lookup (artifact_id → type)
│   ├── locations/          Verified artifact identity → URI mappings
│   ├── metrics/            Metric values (built-in)
│   ├── configs/            Execution configuration snapshots (built-in)
│   ├── csvs/               CSV content (built-in)
│   ├── file_refs/          Complete external files (built-in)
│   ├── appendables/        Appendable JSONL records (built-in)
│   ├── arrays/             Typed n-body array payloads and axis metadata (built-in)
│   └── [custom_type]/      Domain types registered at runtime
├── provenance/             Derivation and execution relationships
│   ├── assignment_decisions/ Admission, winner, cancellation, and reuse decisions
│   └── retained_*/         Ordered occurrences, roles, relations, and frozen context
└── orchestration/          Execution history and step state
    ├── steps/              Step-level state transitions
    └── logical_commits/    Exact plans and verified completion
```

### Why three groups

**Artifact tables** store content and identity. A content row's
`origin_step_number` records its original owner, not every later use.

**Provenance tables** store ordered occurrences, exact producer attribution,
direct relations, collapsed ancestry, and frozen dependency context. Content
deduplication does not collapse these occurrences.

**Orchestration tables** record run membership, step state, and logical commit
completion. Shared content and result membership have
different keys because the same bytes can appear in several accepted results.

The orchestrator writes pending and running step snapshots directly. A terminal
snapshot that accepts persisted results is staged with those results and becomes
visible through their logical commit.

### What persists to the store

Every submitted step divides its data into three buckets:

1. **Persisted scientific artifacts:** Only outputs declared on the outer
   submitted step — plus support artifacts transitively referenced by those
   outputs via `ArtifactTypeDef.reference_policy()` — commit to the scientific
   artifact and provenance tables.
2. **Ephemeral intermediates:** Internal composite child outputs not wired to
   `ctx.output(...)` and callback outputs not re-emitted on the outer step stay
   in worker memory/scratch and are never written to the store. Artisan
   contracts lineage across discarded intermediates.
3. **Diagnostics only:** Execution timings, `CommandRecording`, bounded
   `tool_output`, GPU/resource observations, failure logs, and replay snapshots
   live under `_artisan/diagnostics/` and are excluded from `PublicationExport`.

To inspect which outer outputs are declared — and, for composites, which child
outputs are exported vs. ephemeral (`composition.exports` and
`composition.ephemeral_outputs`) — run `artisan op describe <name> [--params JSON]`
or call `artisan.registry.describe()` in Python.

### The artifact index

The `index` table maps each `artifact_id` to its type and origin step number.
This locates an artifact's content table without scanning every artifact type.

The index has one row per artifact without content bytes. It also supplies type
and step maps for provenance graphs.

External locations form a separate global relation keyed by `(artifact_id,
uri)`. Content tables keep digest and size descriptors but do not own paths.
This separation lets verified external bytes move or gain a replica without
changing the artifact ID, and prevents first-writer location loss during
deduplication.

### The provenance store

Provenance queries (ancestor/descendant lookups, edge loading, type maps, step
maps) are handled by a dedicated `ProvenanceStore` class. `ArtifactStore`
exposes the `ProvenanceStore` through a `provenance` accessor rather than
mixing graph traversal with artifact content access. Provenance queries can
traverse the edge tables without loading artifact payloads.

---

## Registry-driven extensibility

An application registers a type by defining its artifact model and type
definition. The type participates in staging, content-addressed commitment,
provenance, and cache reuse without modifying framework storage code.

Registration happens when the defining module is imported. Install the
application and select its trusted modules in every process that uses its types.

Types can be added to a store that already holds data. Reading treats a type
without artifacts as empty; creating or resuming a pipeline, or submitting a step,
creates its table. If the artifact index lists artifacts of a type whose table is
missing, the store is damaged and does not open.

A process that lacks a type can list runs, trace lineage, read every other type,
and add new results. Loading an artifact of the missing type, resuming a run that
wrote one, and repairing the store fail before changing anything, with an error
that names the type or table and asks for the module that registers it. See [Load application definitions](../how-to-guides/configuring-execution.md#load-application-definitions-in-every-process)
and [Create Artifact Types](../how-to-guides/creating-artifact-types.md).

## The staging-commit pattern

Staging separates concurrent worker output from shared table writes.

### The core idea

(shared-state-is-never-mutated-concurrently)=
Workers never write to shared Delta tables. Each stages a complete result in its
own delivery directory. The controller verifies the selected delivery against
its admission and records a winner before publishing its table effects. A
terminal step plan selects accepted unit results; this is separate from worker
packing and from each unit's completion.

```
Creator worker
    └─ delivery directory
        ├─ retained content and occurrence tables
        ├─ required external files
        └─ retained-result.json (published last)
                     │
Controller: verify admission and seal → claim winner → apply exact plan
                     │
              verify effects → complete → select in step result
```

Distinct deliveries have distinct identities and directories. A retry cannot
overwrite an earlier delivery, and a complete directory cannot grant itself
permission to become a pipeline result.

### Why staging directories are sharded

Operation scratch paths use a two-level hash shard: the first
two and next two characters of the execution run ID become directory levels
(`{run_id[0:2]}/{run_id[2:4]}/`). This prevents creating a single directory
with thousands of subdirectories, which would degrade filesystem performance on
both local and networked filesystems.

### The sentinel file

A unit's `retained-result.json` seal binds its delivery identity, output
projection, Parquet inventories, and external file digests. Creators and curators use
the same seal. The controller checks the complete inventory; it never treats a missing
output file as a successful execution with no outputs.

Once sealed, the shard is immutable. Provider logs that arrive later are stored
separately under `_artisan/worker_logs/` in the Delta root; use
[`inspect_worker_log()`](../how-to-guides/debugging-executions.md#inspect-provider-logs)
to read them. An unsealed shard remains incomplete evidence.

### Why not write directly to Delta Lake?

**Concurrency.** Delta Lake uses optimistic concurrency control. Isolating
worker staging avoids workers competing to update the same shared tables;
the orchestrator coordinates those writes.

**Partial failure isolation.** Incomplete worker staging is not accepted as a
successful result. Finished sibling work and staged failure records can still
be persisted according to the step's failure policy.

**Consistency checks.** Before selecting a curator result for acceptance, the
controller checks that every artifact the result references was visible to the
curator at admission or staged by that same unit. It validates the artifact
types and content and verifies external bytes against the recorded identity.

---

## NFS consistency

Creator workers are store-blind: they never write directly to Delta tables.
Shared-filesystem providers (such as Slurm on NFS) stage into a shared local
`staging_root`, where delayed visibility requires publishing the seal only
after payload writes complete. Remote providers without a shared filesystem
transfer deliveries explicitly: `ModalRunner` transfers admitted inputs and
sealed deliveries over an ephemeral Modal v2 volume and downloads each sealed
delivery into controller-local `staging_root` before acceptance. A visible
directory or successful scheduler exit does not establish complete transfer:
inventory and commit-plan verification check the actual bytes before acceptance.

---

## Memory and local scratch space

Persistence processes payloads in bounded batches. Workers write successive
Parquet row groups; the orchestrator captures verified staging on local disk,
compares planned keys, and reads only the relevant historical content. It writes
destination files sequentially and adds all files for one table effect in one
Delta transaction. Recovery and explicit repair use the same bounded readers.
A small deposit therefore does not load the whole historical content table.

The orchestrator needs writable local temporary storage alongside the local
Delta and staging roots. Allow space for captured staging, canonical comparison
data, and a destination file being written. Binary content expands when written
to the canonical comparison spool, so scratch can exceed the compressed staging
size substantially. Exhausting scratch fails the operation and retains durable
staging for inspection or retry. Artisan does not fall back to collecting the
payload in memory.

The orchestrator checks a creator result one artifact at a time and commits its
content from the captured files. Reading an accepted result also checks every
artifact, then keeps the first 16 MiB in memory. Larger artifacts beyond that are
read and checked again each time you use one, so go through them once rather than
in repeated random order.

Memory still includes planned keys, file metadata, lineage, the largest
individual artifact or metadata row, and the Parquet decoder's page and
dictionary buffers. A legacy file with a very large page or dictionary can
therefore require more memory than the normal batch allowance. Generic
operations may also retain their complete input or output collections before
recording begins.

`IngestCSV` converts and stages one complete CSV at a time, releasing prior
content before converting the next file. Each CSV still needs to fit in worker
memory, including parsing and serialization overhead. Importing many CSVs no
longer requires keeping all converted CSVs in memory together. See
[ingesting external files](../how-to-guides/building-a-pipeline.md#ingest-external-files)
for the execution and failure behavior.

---

## Commit ordering

A commit plan records the exact staged files and expected rows for a write
spanning several Delta tables. After a crash, it identifies completed and
remaining writes. Artisan creates the plan automatically.

A plan alone does not grant acceptance or prove that data was committed. The
creator result path follows this sequence:

```text
Validate exact admission, output contract, seal, and files
        ↓
Record winning delivery (before any recovery can accept it)
        ↓
Seal exact effects; publish verified artifact content and external files
        ↓
Write occurrence membership, relations, and dependency context
        ↓
Verify effects and mark this result complete
        ↓
Publish terminal step selection, including any accepted cache sources
```

The writer verifies the planned effects before recording completion. That
completion is part of the visibility proof: supported readers also require the
selected admission, owner, and result membership to agree. A crash can leave
physical table writes behind without making them accepted pipeline results.

Completion also gives the commit the next number in one sequence for the whole store.
A row in `steps` that no commit owns, such as "running", gets a number from the same
sequence. So one number describes everything that the store showed at some moment:
what completes later always has a higher number, even if its rows were written before.

Units of a step that finish at about the same time go through this sequence
together, so a step with many small units writes far fewer Delta versions and
files. A group holds at most 16 units and 16 MiB of staged files and admitted input
tables; a larger unit commits alone. A unit that finishes alone commits at once. Each
unit still has its own checks, winning delivery, plan, and completion record. A unit
that fails its checks is left out, and the others commit. Progress shows a unit as
accepted when its group is complete. After a crash, recovery finishes each selected
unit separately.

Write order does not replace a multi-table transaction. Each Delta write is
atomic independently; Artisan's completion checks coordinate visibility across
them. Raw Delta readers bypass those checks and may expose unfinished effects.
Pending and running step snapshots remain observable while work is in progress.
See [Crash recovery](storage-and-delta-lake.md#storage-crash-recovery) for handling incomplete plans.

---

## Deduplication during commit

Content addressing enables automatic deduplication at commit time. The
committer compares rows with the same artifact ID and reuses matching content
from completed commits. When units that commit together produce the same artifact,
the first unit writes its row. Different content or semantic metadata under the same
ID is an integrity error.

Reproducing an identical artifact adds no content row; the new execution still
records its own attempt and provenance. Deduplication requires no configuration.

The content row and artifact index retain the first committed
`origin_step_number`, even when later steps produce or import the same artifact.
That origin is checked against its owning commit. Current-run membership comes
from execution and cache-reuse relations, so reusing an artifact does not move
its original row.

Content tables and the artifact index deduplicate by artifact ID. Locations
deduplicate by `(artifact_id, uri)`, preserving additional verified locations.
Occurrence and relation keys retain producer attribution. Exporting `[B, A, B]`
therefore preserves three ordered positions even when A and B have identical
content IDs.

---

## Staging preservation

Uncommitted staging is retained after cancellation, failure, or interruption.
With the default `preserve_staging=False`, Artisan removes only files that match
a completed commit plan after verifying all of its Delta effects. It leaves
unlisted or changed files in place. Cancelling a step is never proof that its
staged work was committed.

Set `preserve_staging=True` to keep those files even after successful commitment,
for example to investigate a worker result. This controls staging retention;
`preserve_working` independently controls the worker's temporary working files.
Preservation applies to the current action. A later recovery or repair with
preservation off verifies the corresponding committed batch before cleaning its
retained files. Immediate cleanup uses the verification from the commit that
just finished. If a filesystem error interrupts creator delivery cleanup after
completion, Artisan logs a warning and leaves the commit complete. Staging files
may remain.

(storage-crash-recovery)=
## Crash recovery

A worker seal proves that a staged result is complete; it does not authorize
acceptance on its own. Normally the controller records the winning delivery for
an exact execution unit, then publishes its table effects and completion record.
If the controller stops after recording that claim, resume or offline repair can
finish the same result. A second delivery cannot replace it or supply different
table rows. Repeated recovery converges on the same accepted membership. If
cancellation wins before a claim, a later worker result remains unaccepted, even
if sealed.

If the controller crashes after workers finish sealing results in `staging_root`
and before those results are claimed, `PipelineManager.resume()` (with the
default `recover_staging=True`) and `artisan store abandon-step` can verify and
adopt valid seals for a non-cancelled interrupted step when this process holds
the OS writer lock on `_artisan/writer.lock`. Adoption verifies each seal's
exact delivery location, content digests, referenced stored inputs, and
uniqueness (two seals naming one attempt are both rejected) before committing
valid seals in groups.

When every unit of that interrupted `running` step settles during `resume()`,
Artisan publishes the step with its recorded `failure_policy`, pre-crash unit
failures, and any step-level infrastructure error, and closes strictly queued
downstream `pending` steps as `skipped` (`skip_reason="controller_interrupted"`).
If any unit still lacks a seal, already-adopted units remain committed and
`resume()` raises `PersistenceIntegrityError` naming the step, unsettled units,
and `artisan store abandon-step --confirm-terminated`. Damaged seals, damaged
referenced inputs, or duplicate seals raise `StoreIntegrityError` on `resume()`.
On filesystems that reject `flock`, or when `abandon-step --take-over` bypasses
the lock, seal adoption and `pending` auto-close are skipped.

Another run can produce the same artifacts before the interrupted commit is
recovered. Its later steps read the completed rows and ignore the unfinished ones.
Recovery then deletes the interrupted commit's own rows for artifacts that a
completed commit already supplies, after checking that their content is the same.

`PipelineManager.resume()` restores the selected run's accepted state after
finishing claimed commits and adopting eligible seals. Creating a new pipeline
never scans orphan staging or claims prior output. Already accepted results may
still be reused under ordinary cache rules. Recovery does not restart scientific
computation, reconnect to a scheduler job, or infer that a recorded running
worker has stopped.

Unclaimed, incomplete, or uncertain evidence remains available for diagnosis.
When inspecting a recovered run, use the
[selected step attempt](../how-to-guides/inspecting-provenance.md#select-the-run-you-want-to-inspect).
Recovering files from an earlier success does not replace a later failed or
unfinished attempt.
`preserve_staging=True` keeps staged files after successful publication; it does
not make them acceptance authority. Diagnostic replay attempts cannot become
ordinary cache entries or supply ordinary recovery results.

Only one process writes to a store at a time. Creating or resuming a pipeline,
replaying an execution, `artisan store repair --apply`, and `artisan store
abandon-step` take a lock on `_artisan/writer.lock`. A second process is refused
with `StoreInUseError`, which names the run, process, host, and start time of the
first. Pipelines in one process share the lock and can run at the same time.
Readers never take it. The operating system releases the lock when the process
ends, however it ends, so the file never needs to be removed. On shared
filesystems where `flock` is only enforced within one host, confirm that any
controller on another host has stopped before resuming. See
[a store that another process is writing](../how-to-guides/configuring-execution.md#a-store-that-another-process-is-writing).

Use
[explicit store repair](../how-to-guides/configuring-execution.md#recovering-from-crashes)
to inspect evidence read-only, then apply eligible recovery deliberately.
`artisan store repair` only finishes already-selected publications; it never
chooses a new winner, modifies incompatible store manifests, or fabricates
missing decisions.

When a driver crash leaves a step `pending` or `running` with no frozen terminal
plan, or when mid-flight cancellation times out into `failed` with
`cancellation_status=unknown`, `PipelineManager.resume()` blocks new
submissions until the operator confirms worker termination and runs
`artisan store abandon-step --confirm-terminated --reason ...` (or
`abandon_unfinished_step()`). For a non-cancelled `running` step when the OS
writer lock is held (without `--take-over`), abandonment adopts valid staged
seals first, reports any damaged or duplicate seals in `refused_seals`, and
fences only the remaining unsettled units so late worker seals remain ineligible.
Pre-crash unit failure reasons and already-accepted winning units are preserved
for cache reuse. If every unit settles cleanly without abandonment fences (and
not under whole-step reuse or cancellation), the step publishes under its
recorded failure policy without setting `abandoned_by_operator` in
`StepResult.metadata`, while still recording the audit under
`_artisan/diagnostics/abandonment/`. When `cancellation_status` is `unknown`,
abandonment writes an immutable `OwnershipResolution` record under
`_artisan/ownership-resolutions/<step_run_id>.json` without mutating historical
`steps` rows or fabricating `confirmed` cancellation proof.
`export_publication()` accepts validated ownership-resolution records, exporting
a sanitized resolution summary while preserving historical
`cancellation_status="unknown"` and omitting `_artisan/diagnostics/` (including
any cloud handle IDs).

---

## Compaction and maintenance

Repeated appends create small Parquet files. Queries slow down as they need to
open more files.

**Compaction** merges small files into larger ones. It can optionally apply
Z-ORDER clustering, which co-locates rows with similar values in key columns
(e.g., `artifact_id` for content tables, `step_run_id` for the
steps table). Z-ORDER improves predicate pushdown performance for queries
that filter on those columns.

**Vacuum** removes stale data files that are no longer referenced by the Delta
transaction log. The default retention period is 7 days. Choose retention long enough for your
readers and recovery needs; older table versions can lose their data files after
vacuum.

Do not run Delta Lake's log cleanup (`DeltaTable.cleanup_metadata()`) on a store:
it deletes the log entries that recorded results need.

Maintenance must preserve the evidence and physical schemas used by accepted
results and recovery. Stop writers and retain the versions needed by active
readers before performing Delta-level maintenance.

---

## Compression

Worker staging and orchestrator Delta writes use zstd compression.

---

## Caching at the execution level

Cache lookup binds the admitted recipe, resolved software, exact input semantics,
and original accepted producer. On a hit, the controller records the selected
source result for the current attempt. It skips that work without creating a
new scientific producer or copying artifact rows.

Run-scoped readers resolve directly accepted and reused result membership.
They select the newest attempt at each logical
step, so a failed newer attempt does not expose an older success. Select an
explicit `step_run_id` for historical evidence. Artifact origin step numbers
remain unchanged. There is no cache service, TTL, or manual invalidation.

For the full two-level caching mechanism (step-level and execution-level), see
[Execution Flow](execution-flow.md#two-level-caching).

---

(reading-pipeline-results)=
## Reading pipeline results

Use Artisan's inspection helpers, `ArtifactStore`, and `ProvenanceStore` to read
accepted results. They validate selected result ownership, completion, membership,
and artifact content. For a store shared by several runs, select the
`pipeline_run_id` when inspecting run results. A cached artifact retains its
original content row and origin step; the current run's execution and cache-reuse
relations identify where it was used.

A live-store query uses one read snapshot for artifact and provenance lookups
within that query. For example, `ArtifactStore.get_associated` resolves the
relationships and loads their artifacts from the same snapshot. A later query
captures a fresh view. Readers may collect metadata to assemble ordered outputs
or traverse provenance. Use read-only
[store repair inspection](../how-to-guides/configuring-execution.md#recovering-from-crashes)
when you need a historical integrity audit.

Delta-compatible tools remain useful for physical inspection. Direct
`pl.scan_delta(...)`, DuckDB, or other raw queries bypass Artisan's completion
filter and artifact validation. Their rows are not necessarily accepted
results, especially after an interrupted commit. Per-table version history also
does not reconstruct a complete historical run or its external files.

See [Inspect Pipeline Results and Provenance](../how-to-guides/inspecting-provenance.md)
for supported readers and run selection, and
[Exploring Results](../tutorials/01-getting-started/02-exploring-results.ipynb)
for an interactive example.

---

## Cross-references

- [Artifacts and Content Addressing](artifacts-and-content-addressing.md) --
  Content hashing, deduplication, and the draft/finalize lifecycle
- [Execution Flow](execution-flow.md) -- Dispatch, execution, and step tracking
