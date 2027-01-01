# Storage and Delta Lake

Artisan stores artifact content, provenance, and execution history in Delta
Lake tables. Workers stage isolated outputs; the orchestrator commits them and
records when the complete result is safe to read.

---

## The store format is explicit

Every Artisan store contains `_artisan/store.json` with the exact manifest:

```json
{"format":"artisan.store","version":8}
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
commits bottom-up — writing payload files, content and index rows, and
provenance rows before appending the unit's settled row to
`orchestration/units` — and reads top-down from `orchestration/steps` and
`orchestration/units`. Partial writes left by a crash never appear in settled
units or in Artisan's readers.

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
│   ├── edges/              Parent, association, and reference edges per unit
│   ├── occurrences/        Ordered input, output, support, and boundary occurrences per unit
│   └── context/            Frozen association, reference, and constant context per unit
└── orchestration/          Execution history and step state
    ├── units/              Settled unit outcomes, cache match keys, and reuse links
    └── steps/              Step-level state transitions, recipes, and terminal counts
```

### Why three groups

**Artifact tables** store content and identity. A content row's
`origin_step_number` records its original owner, not every later use.

**Provenance tables** store ordered occurrences, exact producer attribution,
direct relations, collapsed ancestry, and frozen dependency context in three
flat tables (`edges`, `occurrences`, `context`). Content deduplication does not
collapse these occurrences.

**Orchestration tables** record unit settlement (`orchestration/units`) and
step-level lifecycle transitions (`orchestration/steps`). Shared content and
result membership have different keys because the same bytes can appear in
several accepted results.

The orchestrator writes pending, running, and terminal step snapshots to
`orchestration/steps` after settling the step's units in `orchestration/units`.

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
own unit staging directory (`staging_root/<pipeline_run_id>/<step_run_id>/unit_<idx>/`)
and atomically writes `done.json` last. The controller validates each staged unit,
commits batches bottom-up into the shared Delta tables, cleans up staging, and
publishes the terminal step row once all units settle.

```
Worker unit
    └─ staging_root/<run>/<step>/unit_<idx>/
        ├─ artifact and flat provenance Parquet files
        ├─ required external carrier files
        └─ done.json (published last via atomic rename)
                     │
Controller: validate staged inventory → Phase 1 files_root → Phase 2 artifacts
                     │
            Phase 3 provenance → Phase 4 orchestration/units → Phase 5 cleanup
                     │
            Phase 6 terminal row in orchestration/steps
```

Each unit writes to its own directory, and a directory without `done.json` is
ignored until the marker appears.

### Why staging directories are sharded

Operation scratch paths use a two-level hash shard: the first
two and next two characters of the execution run ID become directory levels
(`{run_id[0:2]}/{run_id[2:4]}/`). This prevents creating a single directory
with thousands of subdirectories, which would degrade filesystem performance on
both local and networked filesystems.

### The sentinel file

A unit's `done.json` marker binds its delivery identity, cache match key,
Parquet table inventories, and external carrier sizes. Creators and curators
use the same marker. The controller checks the complete inventory; it never
treats a missing output file as a successful execution with no outputs.

Once `done.json` is written, the staged directory is immutable. Provider logs
that arrive later are stored separately under `_artisan/worker_logs/` in the
Delta root; use
[`inspect_worker_log()`](../how-to-guides/debugging-executions.md#inspect-provider-logs)
to read them. A unit staging directory without `done.json` remains incomplete.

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

Every unit batch commits bottom-up across five phases, followed by step
completion:

```text
Phase 1: Publish external carrier files into files_root (atomic link/rename)
        ↓
Phase 2: Stream-deduplicate and append artifacts/<type>, artifacts/locations, artifacts/index
        ↓
Phase 3: Append flat provenance/edges, provenance/occurrences, provenance/context
        ↓
Phase 4: Append settled rows to orchestration/units (unit becomes visible)
        ↓
Phase 5: Remove staged unit files (unless preserve_staging=True)
        ↓
Phase 6: Append terminal step row to orchestration/steps once all units settle
```

Readers capture a consistent `FixedStoreView` by pinning Delta table versions
top-down (`orchestration/steps` → `orchestration/units` → `provenance/*` →
`artifacts/*`). Because writers append bottom-up and readers pin top-down, a
settled row in `orchestration/units` always finds all of its provenance and
artifact rows already present, while rows written before a Phase 4 crash remain
invisible to all Artisan readers (unscoped readers filter `artifacts/index`
against settled units).

Completed units finishing around the same time batch adaptively up to 64 units,
64 MiB of staged data, or 2.0 seconds of batch age, reducing Delta log churn on
steps with many small units while streaming large payloads without buffering
full tables in memory.

Write order does not replace a multi-table transaction. Each Delta write is
atomic independently; bottom-up commit order combined with top-down version
pinning and settled-unit filtering coordinates visibility across them. Raw Delta
readers bypass that filter and may see uncommitted rows left by an interrupted
write. See [Crash recovery](storage-and-delta-lake.md#storage-crash-recovery)
and [Compaction and maintenance](#compaction-and-maintenance) for cleanup.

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

Because commits run bottom-up and `done.json` stays in place until Phase 5,
recovery is straightforward and idempotent:

- **Crash before Phase 4:** `orchestration/units` does not yet contain the unit,
  so any Phase 1–3 rows written before the crash are invisible to Artisan
  readers. The unit's `done.json` is still on disk.
- **Same-pipeline adoption on `resume()`:** When `PipelineManager.resume()` opens
  a run with an interrupted non-cancelled `running` step (with default
  `recover_staging=True` and the OS writer lock held), it scans
  `staging_root/<pipeline_run_id>/<step_run_id>/unit_*/done.json`, validates
  each staged inventory, and commits every complete unit idempotently
  (deduplicating any Phase 1–3 rows already written). Unrelated pipelines sharing
  `staging_root` never adopt another pipeline's staged directories, folders
  without `done.json` are ignored, and cancelled steps skip adoption.
- **Step completion or fail-closed block:** If every unit of the interrupted step
  settles during `resume()`, Artisan publishes the terminal step row and closes
  strictly queued downstream `pending` steps as `skipped`
  (`skip_reason="controller_interrupted"`). If any unit still lacks a `done.json`,
  adopted units remain committed and `resume()` raises
  `PersistenceIntegrityError` directing you to confirm worker termination and run
  `artisan store abandon-step --confirm-terminated`. A damaged or truncated
  `done.json` or staged Parquet file raises `StoreIntegrityError`.
- **Operator abandonment:** `artisan store abandon-step` checks remote Modal
  status when dispatch receipts exist, adopts any remaining valid `done.json`
  files (unless `--take-over` bypasses the writer lock), records remaining
  unsettled units as cancelled, and marks the step terminal so already-committed
  units are reused from cache on retry. When `cancellation_status` is `unknown`,
  abandonment writes an immutable `OwnershipResolution` record under
  `_artisan/ownership-resolutions/<step_run_id>.json`.

Only one process writes to a store at a time. Creating or resuming a pipeline,
replaying an execution, `artisan store repair --apply`, `artisan store gc`, and
`artisan store abandon-step` take a lock on `_artisan/writer.lock`. A second
process is refused with `StoreInUseError`, which names the run, process, host,
and start time of the first. Pipelines in one process share the lock. Readers
never take it.

Use `artisan store repair` to inspect store consistency and clean up stray
staging or temporary files, and `artisan store gc` (optionally with `--vacuum`)
to sweep orphaned rows and unreferenced carrier files left behind by interrupted
commits while preserving all committed, failed, and replayable inputs.

---

(compaction-and-maintenance)=
## Compaction and maintenance

Repeated appends create small Parquet files. Artisan automatically writes Delta
checkpoints every 50 commits and runs non-destructive compaction on high-churn
framework tables when active file counts exceed 100, preserving historical Delta
versions for active snapshots.

Use `artisan store gc` to delete orphaned rows (rows whose owning unit never
reached `orchestration/units`) and unreferenced managed carrier files. Pass
`--vacuum` to also remove expired physical Parquet files no longer referenced by
active table versions after confirming no older pinned snapshots are in use.

Do not run Delta Lake's log cleanup (`DeltaTable.cleanup_metadata()`) on a store
while historical pinned snapshots are still needed.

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

When querying the Delta tables directly with Polars, resolve accepted outputs
top-down through `orchestration/steps`, `orchestration/units`, and
`provenance/occurrences` instead of scanning `artifacts/` tables unscoped:

```python
from pathlib import Path

import polars as pl

delta_root = Path("runs/delta")
run_id = "<pipeline_run_id>"

steps = (
    pl.scan_delta(str(delta_root / "orchestration/steps"))
    .filter(pl.col("pipeline_run_id") == run_id)
    .sort("state_sequence")
    .group_by("step_run_id")
    .last()
    .sort("timestamp")
    .group_by("step_number")
    .last()
    .filter(pl.col("status").is_in(["succeeded", "partial"]))
    .select("step_run_id", "step_number", "step_name")
)
units = (
    pl.scan_delta(str(delta_root / "orchestration/units"))
    .filter(pl.col("status").is_in(["completed", "reused"]))
    .join(steps, on="step_run_id", how="inner")
    .select(
        "step_number",
        "step_name",
        "unit_id",
        pl.coalesce("reused_from_unit_id", "unit_id").alias("source_unit_id"),
    )
)
outputs = (
    pl.scan_delta(str(delta_root / "provenance/occurrences"))
    .filter(pl.col("kind") == "output")
    .join(units, on="unit_id", how="inner")
    .select(
        "step_number",
        "step_name",
        "role",
        "artifact_id",
        "artifact_type",
        "source_unit_id",
    )
)
metrics = (
    outputs.filter(pl.col("artifact_type") == "metric")
    .join(
        pl.scan_delta(str(delta_root / "artifacts/metrics")),
        on="artifact_id",
        how="inner",
    )
    .collect()
)
```

`pl.coalesce("reused_from_unit_id", "unit_id")` maps both newly completed
(`status == "completed"`) and cache-hit (`status == "reused"`) units back to
the original executing `unit_id`. Prefer Artisan's own readers
(`inspect_membership`, `inspect_metrics`, `ArtifactStore`) whenever you want
top-down snapshot pinning and content-hash verification.

See [Inspect Pipeline Results and Provenance](../how-to-guides/inspecting-provenance.md)
for supported readers and run selection, and
[Exploring Results](../tutorials/01-getting-started/02-exploring-results.ipynb)
for an interactive example.

---

## Cross-references

- [Artifacts and Content Addressing](artifacts-and-content-addressing.md) --
  Content hashing, deduplication, and the draft/finalize lifecycle
- [Execution Flow](execution-flow.md) -- Dispatch, execution, and step tracking
