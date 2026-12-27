# Artifacts and Content Addressing

An **artifact** is typed pipeline data, such as a dataset, metric, configuration,
or file reference. Its ID depends on its type, content, and semantic metadata.
Changing those values creates a different artifact.

---

## Content addressing

An artifact's identity is a versioned hash of three things: its registered type,
its type-owned canonical content, and common semantic metadata such as its name,
extension, and `metadata` mapping. The result is a 32-character hexadecimal
string. Equal bytes in different types or with different semantic metadata
identify distinct artifacts.

Runtime state does not enter identity. The producing step number, source URI,
managed storage URI, and materialized path may change without changing what the
artifact means.

**Deduplication.** If two operations produce the same typed semantic artifact,
only one content row is stored. Commit verification checks that content and
semantic metadata agree before reusing an existing ID; a conflict is an
integrity error.

**Deterministic caching.** Cache keys include artifact identities and the declared
invocation. Input roles, order, grouping, and duplicates affect the key.

**Stable provenance references.** Finalization prevents assignment to durable
fields. Serialization, verification, and materialization also check for nested
mutation. A lineage edge refers to validated artifact identities; changing the
content requires a new draft and identity.

---

## Why xxh3_128?

The framework uses the non-cryptographic xxHash algorithm `xxh3_128` for
deterministic content hashing with low overhead. It does not authenticate
untrusted content or provide protection against deliberate hash collisions.

---

## The draft/finalize lifecycle

Artifacts follow a two-phase lifecycle that separates construction from
identity assignment.

```
Draft phase                          Finalize phase
┌──────────────────────┐             ┌──────────────────────┐
│ content is set       │   ──────>   │ hash is computed     │
│ artifact_id is None  │  finalize() │ artifact_id is set   │
│ mutable              │             │ semantically frozen   │
└──────────────────────┘             └──────────────────────┘
```

Build content, names, metadata, and derived fields during the draft phase.
`finalize()` validates that state and assigns its identity.

Finalization is idempotent when the artifact is unchanged. Calling it again also
checks the saved identity snapshot, so nested mutation cannot pass silently. The
framework finalizes creator drafts after postprocess and curator drafts after
`execute_curator`.

Drafts remain mutable while an operation builds them. After finalization,
`materialized_path`
and locators explicitly declared by external artifact types remain mutable;
embedded source-path fields and all other durable state do not.

---

## Artifact types

The framework defines six built-in artifact types:

| Type | What it stores | Content format | Why a separate type |
|------|---------------|----------------|---------------------|
| **Metric** | Computed properties (scores, statistics, counts) | JSON-encoded bytes | Queryable structured data, often aggregated across runs |
| **Config** | Execution parameters and tool configurations | JSON-encoded bytes | Can reference other artifacts via `$artifact` patterns |
| **CSV** | CSV tabular data | Raw CSV bytes | Captures schema metadata (columns, row count) at creation |
| **File ref** | Complete external files, including existing inputs and generated outputs | Digest and size descriptor (bytes stay at a verified location) | Keeps files of any size outside content tables |
| **Appendable** | Individual records in a shared JSONL file | Metadata only (each record lives in the JSONL file) | Many records share one file; each is addressed by `record_id` |
| **Array** | Typed dense and sparse n-body arrays (numeric, boolean, string, or closed ordered categories) | Arrow IPC stream + JSON axis descriptors | Preserves n-body shape, native nulls vs. `NaN`, symmetry, and optional subject bindings without schema explosion |

Each type has its own Delta Lake table, so a metrics query can scan
`artifacts/metrics` without reading unrelated artifact types.

The global **artifact index** maps each `artifact_id` to its type and origin
step number. Readers use it to locate content by ID without scanning every
type's table.

### Metrics vs. arrays vs. domain artifacts

Choose between the built-in structured types and a custom domain type by
what the data represents:

- Use **`MetricArtifact`** (`metric`) for lightweight scalar summaries, counts,
  and small JSON scorebags.
- Use **`ArrayArtifact`** (`array`) for typed dense or sparse n-body arrays
  aligned with named entity axes (`ArrayAxis`), fixed-shape value vectors,
  explicit null vs. `NaN` semantics, closed ordered categories, or optional
  `subject_id` bindings to upstream artifacts (validated by
  `resolve_array_references`). Keep compact per-element labels inside
  `ArrayAxis.coords`, and emit separate `ArrayArtifact`s for large or
  independently computed tracks rather than packing large arrays into `coords`.
- Define a **custom `Artifact`** — or subclass `ArrayArtifact` with its own
  `ArtifactTypeDef` when an array representation needs a dedicated Delta table
  and key — when the domain type requires specialized structure, custom
  verification, or separate persistence.

### Shared fields

Content tables store `artifact_id`, `origin_step_number`, `metadata`, and the
type-specific fields added by each concrete type. `artifact_type` is implied by
the table and recorded explicitly in the artifact index. External locators are
stored separately in `artifacts/locations`, where one artifact may have more
than one verified URI. See the `Artifact` model through
[Python API lookup](../reference/python-api.md) for field definitions.

`origin_step_number` is global production metadata, not current-run ownership.
When an artifact is served from cache, run-scoped queries derive its current
logical step from that run's step-to-execution membership. Query results can
therefore expose both an original step and a current step without rewriting or
duplicating the content-addressed artifact.

### Config artifacts and cross-references

Config content can contain `$artifact` references: JSON objects such as
`{"$artifact": "<32-character artifact ID>"}`. The consuming input spec chooses
how to use them:

- With normal config materialization, Artisan writes referenced artifacts first
  and substitutes their local paths into the config file. These paths belong
  to the worker that materialized the config.
- With `materialize=False` and `resolve_references=True`, preprocessing receives
  the unchanged config plus a read-only mapping of hydrated, materialized direct
  dependencies. The mapping remains available in postprocess. A referenced
  config is materialized with its reference markers intact.

For a command that runs in a separate tool environment, prepare files with
paths the command can access. Artisan preserves paths embedded inside file
contents. The producing operation declares the config's parents explicitly
in either delivery mode. See
[Read typed config dependencies](../how-to-guides/writing-creator-operations.md#read-typed-config-dependencies).

### External artifacts and verified locations

`FileRefArtifact` (`file_ref`) represents a complete external file of any size.
It identifies the bytes by their content digest and size, not by a path.
Existing input files and generated output files use this same type; there is
no size cutoff. `AppendableArtifact` identifies a record within a shared JSONL
file and adds its record ID to the digest and size. Moving verified bytes to
another URI preserves identity.

Persisted `FileRefArtifact` instances expose their managed local path under
`files_root` as `path` (before commitment, drafts reference the file's source
or working path); `AppendableArtifact` records use `external_path`. The
location table may hold several verified paths for one artifact without
rewriting the artifact row. During hydration from a live store, Artisan tries
locations under the configured local `files_root` first and falls back to
another registered location if needed. An invalid location or a content
mismatch raises an integrity error.

Because creator workers are store-blind, they never write directly to
`files_root`. Function creators write retained files to `ExecuteInput.files_dir`,
and command creators copy selected outputs into `PostprocessInput.files_dir` in
postprocess. When sealing a delivery, the worker copies and verifies every
retained `EXTERNALLY_BACKED` file (including `FileRefArtifact` payloads) into
its delivery directory as an immutable carrier before sandbox cleanup. During
controller acceptance, Artisan verifies those carriers and publishes them into
the local `files_root`, recording the managed paths in `artifacts/locations`.
Unselected command outputs remain temporary, and every committed
`FileRefArtifact` carrier is copied into `files_root` regardless of file size.
Only `EXTERNAL_REFERENCE` artifacts (such as `ExternalFilesArtifact` and
`ModelWeightsArtifact` in `artisan.schemas.external_artifacts`) leave payloads
in place outside `files_root` and verify them through an explicit descriptor
and preparation receipt. See
[Retain command-generated files](../how-to-guides/writing-creator-operations.md#retain-command-files)
for the staging and drafting pattern.

Verification and materialization stream bytes in bounded chunks and compare
both digest and size. A finalized FileRef materializes to
`directory/artifact_id/original_filename`, using the recorded original name
and extension. Distinct artifacts with the same name have separate directories.
Use the path returned by `materialize_to()`. Drafts must
be finalized before materialization. For small files, `read_content()` is a
convenience that reads and caches the entire verified file in memory; for large
files, read the materialized path incrementally.

---

## Extensibility: adding new artifact types

Applications add types by defining an artifact model and a type definition
that binds its key, table path, and model. Registration happens when the type
definition class is imported. It requires a matching concrete artifact type,
a unique non-reserved table path, and, for external types, the common locator,
verification, and materialization contract.

Every type admitted for execution also declares a required-reference policy.
This policy identifies other artifact occurrences needed to use the artifact's
content. A self-contained type sets `required_references = None`.

Keep these classes in the application package. Every worker, reader, repair
process, and replay process that needs the type must load its definitions.
Declare trusted application modules before opening the store; importing a type
in the driver alone is not enough for fresh processes. See
[Create a New Artifact Type](../how-to-guides/creating-artifact-types.md#load-the-type-in-every-process).

---

## Hydration: controlling what gets loaded

Hydration controls what the operation receives. Full hydration supplies embedded
content or external content descriptors. For FileRef, the store loads metadata,
selects a location, and streams the file to verify its digest and size; it does
not cache the complete file bytes. ID-only delivery supplies references for
passthrough operations such as Filter and Merge. An input spec can choose a
different mode for each role. Non-hydrated artifacts are not materialized to disk.

Before cache lookup or dispatch, the orchestrator still loads input content
to validate identities and verifies external bytes. Filter can therefore route
dataset IDs while pipeline preparation still reads their content. Merge is an
exception: its inputs are first checked only against the records of the store. The
controller verifies their content without loading them when it accepts or reuses the
result.
For supported result queries, see
[Reading pipeline results](storage-and-delta-lake.md#reading-pipeline-results).

---

## How content addressing enables caching

Cache keys combine artifact identities with the operation and its version, parameters, and
effective configuration. Execution keys describe one batch; step keys describe
the full prepared input snapshot and include the step number. Both use the same
validated inputs, preserving roles, grouping, order, types, and duplicates.

Both levels identify the declared invocation. Reuse also depends on the
operation's cacheability and the applicable cache policy. Operations that read
mutable external state must set `cacheable=False`. See
[operation cacheability](operations-model.md#cacheability) for when to increment
the operation version or disable reuse.

A hit reuses an existing execution and its output edges. The current step keeps
its own attempt ID and records which executions it reused.

For the full two-level caching mechanism, see
[Execution Flow](execution-flow.md#two-level-caching).

---

## Cross-references

- [Using results in later work](design-principles.md#using-results-in-later-work) -- How later
  analyses use stored results and their relationships
- [Storage and Delta Lake](storage-and-delta-lake.md) -- How artifacts are
  persisted, table layout, and the staging-commit pattern
- [Execution Flow](execution-flow.md) -- How artifacts are materialized,
  produced, and finalized during execution
- [Provenance System](provenance-system.md) -- How provenance edges reference
  artifact IDs
- [Creating Artifact Types](../how-to-guides/creating-artifact-types.md) --
  Step-by-step guide to adding new artifact types
- [Exploring Results Tutorial](../tutorials/01-getting-started/02-exploring-results.ipynb) -- Query artifacts interactively in Delta Lake tables
