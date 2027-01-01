# Write Curator Operations

Use a curator to route, filter, merge, or ingest artifacts in a worker selected
by your runner. It reads a fixed view of the store. Use a
[creator](writing-creator-operations.md) for heavy computation or external tools.

Before writing a custom curator, check whether a
[built-in operation](#built-in-curator-operations) already does what you need.

**Prerequisites:** [Operations Model](../concepts/operations-model.md),
[Writing Creator Operations](writing-creator-operations.md).

---

## Minimal working example

This example implements a merge to show the curator contract. For ordinary
pipeline merging, use the built-in `Merge` operation.

Put custom curator definitions in an installed application module such as
`example_ops.curators` before submitting them to a pipeline worker.

```python
from __future__ import annotations

from enum import StrEnum, auto
from typing import ClassVar

import polars as pl

from artisan.operations.base import OperationDefinition
from artisan.schemas import (
    ArtifactTypes,
    CuratorInput,
    InputSpec,
    OutputSpec,
    PassthroughResult,
)
from artisan.storage import ArtifactStore


class SimpleMerge(OperationDefinition):
    """Merge multiple artifact streams into a single output."""

    name = "simple_merge"

    runtime_defined_inputs: ClassVar[bool] = True
    independent_input_streams: ClassVar[bool] = True

    inputs: ClassVar[dict[str, InputSpec]] = {}

    class OutputRole(StrEnum):
        merged = auto()

    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.merged: OutputSpec(
            artifact_type=ArtifactTypes.ANY, required=False
        ),
    }

    def execute_curator(
        self,
        inputs: CuratorInput,
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> PassthroughResult:
        merged = (
            pl.concat([frame.select("artifact_id") for frame in inputs.values()])
            if inputs
            else pl.DataFrame({"artifact_id": []})
        )
        return PassthroughResult(
            success=True,
            passthrough={"merged": merged["artifact_id"].to_list()},
        )
```

Use it in a pipeline like any other operation:

```python
pipeline.run(
    definition=SimpleMerge,
    name="merge",
    inputs=[output("branch_a", "results"), output("branch_b", "results")],
)
```

---

## Choose curator vs creator

| | Creator | Curator |
|---|---------|---------|
| **Purpose** | Heavy computation, file I/O | Route, filter, merge, or ingest artifacts |
| **Execution** | Three phases (`preprocess` / `execute_function` / `postprocess`) | Single `execute_curator` method |
| **Resources** | Lifecycle scratch and declared input materialization | Scratch for one invocation and a fixed store view |
| **Dispatch** | Any `AssignmentRunner` (local, Modal, or external provider) | A runner that supports curators (local or external provider; `ModalRunner` refuses them) |
| **Returns** | `ArtifactResult` containing any new artifacts | `ArtifactResult`, `ArtifactStreamResult`, or `PassthroughResult` |

---

## Choose a return type

Return existing IDs with `PassthroughResult`. Return new drafts as a complete
`ArtifactResult` collection or incrementally with `ArtifactStreamResult`.

### `PassthroughResult` — route existing artifacts

Return a subset or union of input IDs, as `Filter` and `Merge` do:

```python
from artisan.schemas import PassthroughResult

return PassthroughResult(
    success=True,
    passthrough={"output_role": ["artifact_id_1", "artifact_id_2"]},
)
```

The `passthrough` dict maps output role names to lists of artifact ID strings.

Return only IDs of inputs; any other ID fails the step. An output role keeps the order
and the repeats of the returned list.

### `ArtifactResult` — create new artifacts

Artifact-producing operations return new drafts. In this fragment, `file_ref` is the
input read into `file_bytes`; the output spec declares
`derives_from={"inputs": ["file"]}`.

```python
from artisan.schemas import ArtifactResult, CSVArtifact, LineageMapping

drafts = [
    CSVArtifact.draft(
        content=file_bytes,
        original_name="dataset.csv",
        step_number=step_number,
    )
]
return ArtifactResult(
    artifacts={"data": drafts},
    lineage={"data": [LineageMapping(
        draft_index=0, source_role="file", source_artifact_id=file_ref.artifact_id,
    )]},
)
```

The `artifacts` dict maps output role names to lists of draft `Artifact`
objects. Drafts are finalized automatically by the framework after
`execute_curator` returns.

### `ArtifactStreamResult` — emit one draft at a time

Use a stream when each output can be converted independently. `IngestFiles`
already provides this behavior: implement `convert_file()` as shown
[below](#pattern-c-ingest-new-artifacts), and the framework stages each draft
before requesting the next conversion.

For a custom ingestion loop, return an iterator of `ArtifactEmission` values.
This fragment assumes resolved `file_refs`, a configured filesystem `fs`, and an
output role `csv` with `derives_from={"inputs": ["file"]}`:

```python
from artisan.schemas import ArtifactEmission, ArtifactStreamResult, CSVArtifact

def emissions():
    for file_ref in file_refs:
        yield ArtifactEmission(
            role="csv",
            artifact=CSVArtifact.draft(
                content=file_ref.model_copy().read_content(fs=fs),
                original_name=f"{file_ref.original_name}{file_ref.extension or ''}",
                step_number=step_number,
            ),
            sources={"file": [file_ref.artifact_id]},
        )

return ArtifactStreamResult(items=emissions(), metadata={"source": "import"})
```

After yielding, do not retain or mutate the draft. Source IDs must be strings;
every output must declare its exact input parents. Streams require static output
roles and support input-parent or root lineage; use `sources={}` for a root.
Sibling-output indices and dynamic roles require `ArtifactResult`.

The complete iterator belongs to one execution and cache unit. A conversion,
validation, iterator-close, or staging failure prevents acceptance of all its
converted outputs. Retained temporary staging is diagnostic evidence, not a
partially imported result. FileRef registration happens before conversion and
may remain in the store after failure. Replay starts again at the first input.

Execution metadata is copied before iteration, including nested values. Changes
made by the iterator do not change the recorded metadata. The framework closes
the iterator on both success and failure when it provides `close()`.

CSV conversion still reads and parses one complete file. Memory includes the
largest conversion, bounded staging buffers, and input/provenance metadata.
`IngestFiles` gives each conversion a disposable FileRef copy so content caching
does not retain all source files. Custom converters must also avoid retaining
their own payload collections. Advance an existing custom ingester's operation
version when adopting this execution contract.

### Preserve result roles and metadata

A curator returning `ArtifactResult` with an empty `outputs` declaration may
return dynamic artifact roles.
After commitment, its `StepResult.output_roles` and `output_types` describe the
roles that contain accepted artifacts. A role containing one type reports that
type; a role containing several types reports `ArtifactTypes.ANY`. Empty dynamic
results have no output roles. Use the completed result's `output(role)` to
reference a dynamic role; asynchronous handles expose the declared contract.
Curators with declared outputs retain those
descriptors, including optional roles with no artifacts.

Metadata from any of the three result models is available at the top level of
`StepResult.metadata` after cache reuse and pipeline reopening. Returning a
framework-owned key fails execution. Reserved keys include `timings`,
`skip_reason`, `status`, `cancelled`, and `skipped`.
Step timings describe the current attempt, while execution timings remain on the
execution record.

For example, `IngestPipelineStep` publishes its actual imported roles and retains
`metadata["ingest_source"]`, including the exact source attempt IDs. Reopening
reads the committed result; it does not repeat the import. `IngestPipelineStep`
remains non-cacheable and performs a fresh source read each time it runs.

---

## Define the operation class

A curator subclasses `OperationDefinition` and overrides `execute_curator`;
no operation-type flag is needed. Import its module in every
process that uses the operation; see
[application loading](configuring-execution.md#load-application-definitions-in-every-process).

For a merge-like operation, `runtime_defined_inputs=True` lets callers choose
input roles, and `independent_input_streams=True` allows different stream lengths.
Artisan supplies artifact IDs in each role's DataFrame. Read content through
the store when your curator needs it.

### Input and output specs

When `runtime_defined_inputs=True`, set `inputs` to an empty dict `{}` — input
role names are provided by the caller at pipeline construction time. You do not
need an `InputRole` enum in this case.

When `outputs` is non-empty, you may define an optional `OutputRole(StrEnum)`
inner class whose values match the `outputs` dict keys. When declared, the
framework validates this match at class definition time.

For curator input and output validation:

- Passthrough outputs use `derives_from=None`. A declared output that produces
  drafts uses the same lineage contract as a creator. A dynamic output role
  produces roots and supplies an empty lineage list.
- `preprocess()` is not required, even when inputs are declared

### Method signature

```python
from artisan.schemas import CuratorInput

def execute_curator(
    self,
    inputs: CuratorInput,
    step_number: int,
    artifact_store: ArtifactStore,
) -> PassthroughResult | ArtifactResult | ArtifactStreamResult:
    ...
```

`inputs` is a read-only mapping from roles to Polars DataFrames with at least an
`artifact_id` column. Existing indexing, iteration, and `.get()` calls work.
Load content, metrics, or provenance through `artifact_store`. Use `step_number`
when creating drafts.

### Associated inputs

Declare associated artifact types with `InputSpec.with_associated`, then read
them from the supplied input context:

```python
inputs = {
    "dataset": InputSpec(artifact_type="csv", with_associated=("metric",)),
}

# Inside execute_curator():
for artifact_id in inputs["dataset"]["artifact_id"]:
    metrics = inputs.associated_artifacts(artifact_id, "metric")
```

These are the artifacts that a step derived directly from the output you supply, the
same ones that a creator is given. An equal artifact from another step or an earlier
run does not add its own. If two inputs of the step have the same ID, that ID has the
artifacts of both. An input given by ID alone has everything that any step derived
from that ID.

The framework finds the associated artifacts before it looks for an earlier result.
They count as inputs: a step is reused only when they are the same, and replay uses
the same ones. Undeclared primary/type pairs raise `ValueError`. Use this instead of
searching the store when those artifacts affect the result.

(when-a-curator-is-reused)=
### When a curator is reused

A curator runs as one unit. Its result is reused when the settings, the software, and
the content, names, roles and order of its inputs match, and when the curator read
nothing else from the store. A curator that read more runs again every time, because
its result can change when the store does. The run output then says
`curator searches the store`.

| Reading only the inputs | Reading more of the store |
| --- | --- |
| `get_artifact`, `get_artifacts_by_type`, `load_metrics_df`, `load_type_map` and `load_original_names` with IDs of inputs or their associated artifacts | The same methods with any other ID |
| `artifact_store.filesystem.open` for reading the file of an input, as `read_content(fs=...)` does | Any other use of `artifact_store.filesystem` outside `files_root` |
| Files in `artifact_store.files_root` | Queries such as `artifact_store.provenance`, `load_artifact_ids_by_type` and lineage |

Artifacts, metrics and names that these methods return are checked against the artifact
ID. If the stored content is damaged or missing, the method raises
`ArtifactIntegrityError`.

A curator that reads other files, a network service, or another store through its own
code must set `cacheable = False`, as a creator must.

### Read and write files

Read the file of an input through `artifact_store.filesystem`. The bytes must match the
digest that was recorded for that input. If the file changed, the step fails, even when
the curator catches the error.

To write files, use `artifact_store.files_root`. It is an empty directory for one run of
the step. Return an artifact that names the file, and Artisan checks the file and keeps
it with the result. Other files in the directory are not kept, and a failed or stopped
step leaves nothing that a later step can see. A curator cannot write to the store.

### Credentials

Artisan refuses a curator whose parameters contain a credential, as it does for creators.
See [Supply credentials safely](debugging-executions.md#supply-credentials-safely).

---

## Implement `execute_curator`

The following classes use the imports from the `SimpleMerge` example.

### Pattern A: Filter (passthrough)

Select artifacts whose `original_name` contains a substring. Return matching
IDs in input order, preserving repeated occurrences.

```python
from enum import StrEnum, auto

from pydantic import BaseModel, Field

from artisan.schemas import ArtifactTypes


class NameFilter(OperationDefinition):
    name = "name_filter"

    class InputRole(StrEnum):
        passthrough = auto()

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.passthrough: InputSpec(
            artifact_type=ArtifactTypes.CSV, hydrate=False, materialize=False
        ),
    }

    class OutputRole(StrEnum):
        passthrough = auto()

    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.passthrough: OutputSpec(
            artifact_type=ArtifactTypes.ANY, required=False
        ),
    }

    class Params(BaseModel):
        contains: str = Field(default="", description="Substring to match.")

    params: Params = Params()

    def execute_curator(
        self,
        inputs: CuratorInput,
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> PassthroughResult:
        pt_df = inputs.get("passthrough", pl.DataFrame({"artifact_id": []}))
        ids = pt_df["artifact_id"].to_list()

        artifacts = artifact_store.get_artifacts_by_type(ids, ArtifactTypes.CSV)
        matching_ids = {
            artifact_id
            for artifact_id, artifact in artifacts.items()
            if artifact.original_name and self.params.contains in artifact.original_name
        }
        passed = [
            artifact_id for artifact_id in ids if artifact_id in matching_ids
        ]

        return PassthroughResult(
            success=True,
            passthrough={"passthrough": passed},
        )
```

For metric-based filtering, use the built-in [Filter](#filter) operation instead
of writing a custom one. Filter handles the forward provenance walk needed to
discover descendant metrics.

### Pattern B: Merge (passthrough, multi-stream)

Collect artifacts from multiple input roles into a single output:

```python
class TaggedMerge(OperationDefinition):
    name = "tagged_merge"

    runtime_defined_inputs: ClassVar[bool] = True
    independent_input_streams: ClassVar[bool] = True

    inputs: ClassVar[dict[str, InputSpec]] = {}

    class OutputRole(StrEnum):
        merged = auto()

    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.merged: OutputSpec(
            artifact_type=ArtifactTypes.ANY, required=False
        ),
    }

    def execute_curator(
        self,
        inputs: CuratorInput,
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> PassthroughResult:
        merged = pl.concat(
            [frame.select("artifact_id") for frame in inputs.values()]
        )
        return PassthroughResult(
            success=True,
            passthrough={"merged": merged["artifact_id"].to_list()},
        )
```

(pattern-c-ingest-new-artifacts)=
### Pattern C: Ingest (new artifacts)

Subclass `IngestFiles` and implement `convert_file()` to create artifacts from
external files. The base class resolves every input before conversion, then
emits one draft at a time in input order, including repeated occurrences:

```python
from artisan.operations.curator import IngestFiles
from artisan.schemas import CSVArtifact, FileRefArtifact


class IngestProjectCSV(IngestFiles):
    name = "ingest_project_csv"

    class OutputRole(StrEnum):
        csv = auto()

    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.csv: OutputSpec(
            artifact_type="csv",
            derives_from={"inputs": ["file"]},
        ),
    }

    def convert_file(
        self, file_ref: FileRefArtifact, step_number: int, *, fs=None
    ) -> CSVArtifact:
        content = file_ref.read_content(fs=fs)
        filename = f"{file_ref.original_name}{file_ref.extension or ''}"
        return CSVArtifact.draft(
            content=content,
            original_name=filename,
            step_number=step_number,
        )
```

Usage:

```python
pipeline.run(
    definition=IngestProjectCSV, name="ingest", inputs=["/data/a.csv", "/data/b.csv"]
)
# Raw file paths are auto-promoted to FileRefArtifact before dispatch
```

If `IngestFiles` does not fit your ingestion pattern, implement
`execute_curator` directly and return an `ArtifactResult` with explicit lineage.
`IngestFiles` declares each converted draft's exact `file` parent inside its
conversion loop. Your subclass supplies the output contract and conversion.

Config-producing curators follow the same rule: preserve the intended referenced
parents by declaring them under input roles. Calling
`config.get_artifact_references()` inside the operation can collect exact IDs;
deduplicate repeated references before adding mappings. The executor does not
scan config contents or hydrate source contents to discover parents. Reference
materialization still substitutes paths normally. See
[Config references and ancestry](writing-creator-operations.md#config-references-and-ancestry).

For a generative role, set `derives_from={"inputs": []}` and return
`lineage={"role": []}` alongside its artifact list. A curator with dynamic
output types and `outputs={}` may emit only roots and must include an empty
lineage list for every returned role. `IngestPipelineStep` uses this deliberately
to import artifacts as new roots, including configs; it does not preserve
source-pipeline ancestry or create edges to foreign IDs.

---

(built-in-curator-operations)=
## Built-in curator operations

(filter)=
### Filter

Keep artifacts whose metrics pass all criteria. In an open pipeline, generate
two sample datasets and filter them on their mean score and row count:

```python
from artisan.operations.curator import Filter
from artisan.operations.examples import DataGeneratorWithMetrics, MetricCalculator
from artisan.orchestration import StepStatus

generated = pipeline.run(
    DataGeneratorWithMetrics,
    params={"count": 2, "rows_per_file": 1, "seed": 42},
)
measured = pipeline.run(
    MetricCalculator,
    inputs={"dataset": generated.output("datasets")},
)
filtered = pipeline.run(
    Filter,
    inputs={"passthrough": generated.output("datasets")},
    params={
        "criteria": [
            {"metric": "mean_score", "operator": "gt", "value": 0.2},
            {
                "metric": "summary.row_count",
                "operator": "eq",
                "value": 1,
                "step_number": measured.step_number,
            },
        ],
    },
)
assert filtered.status is StepStatus.SUCCEEDED, filtered.error
assert filtered.metadata["diagnostics"]["total_passed"] == 1
```

Use field names such as `score`, or dotted names such as `quality.score` for
nested values. Operators are `gt`, `ge`, `lt`, `le`, `eq`, and `ne`.

`Filter` declares `cacheable = False`, so it always runs and reports
`operation_not_cacheable` in `cache_reuse` (not `searched_store`). A downstream
step is still reused when `Filter` emits the same artifacts in the same order.

#### Choose which metrics are used

`Filter` uses metrics that its own run accepted before the filter step. Other
runs in the same store do not affect the result, even when they scored the same
artifacts. A metric that a later step passes along, for example through `Merge`,
counts as coming from the first step that has it.

| To use | Do this |
| --- | --- |
| Every metric of this run | Leave out the step selector |
| One step of this run | Set `step`, `step_number`, or both on the criterion |
| Chosen metrics, also from another run | Pass their output as the `metrics` input |

Set a step selector when several steps produced the same field. Use
`step_number` when several steps share a name. A step reused from cache keeps
its position in the current run.

To filter on scores from an earlier run, pass that step's output. The filter then
uses only those metrics, so a criterion cannot name a step as well:

```python
filtered = pipeline.run(
    Filter,
    inputs={
        "passthrough": designs.output("datasets"),
        "metrics": earlier_scores.output("metrics"),
    },
    params={"criteria": [{"metric": "score", "operator": "gt", "value": 0.5}]},
)
```

To combine scores from several steps, pass a list of their outputs.

Pass output references rather than artifact IDs, here and in the steps before the
filter. Artifacts with equal content are stored once, so an ID alone may not tell
which step made the artifact, or from what. The filter fails when that would
change which metrics belong to an artifact.

#### How metrics match artifacts

A metric belongs to its nearest ancestors among the artifacts being filtered.
When `MetricArtifact`s themselves are passed directly as `passthrough`, each
metric matches itself at 0 hops (self-filtering).
Several artifacts can share one metric when their scores are equal. The filter
follows the steps that led to each metric. If two steps made equal artifacts from
different parents, a metric counts only for the parents of the one that was scored.

When you name a step or pass `metrics`, you can also filter artifacts made from
the ones that were scored. If none of the selected metrics descends from an
artifact being filtered, each artifact uses the metrics of its nearest scored
ancestor.

This depends on all artifacts being filtered. As soon as one of them has its own
score among the selected metrics, the others no longer use the scores of their
ancestors and fail the criterion. To see which rule applied, read
`uses_ancestor_metrics` for each entry of `metadata["diagnostics"]["criteria"]`.

#### Missing and conflicting values

A missing, null, or NaN value fails the criterion for that artifact. The step
fails with an error instead of selecting when:

- none of the metrics to use has the field, or the named step does not exist. The
  error lists the fields or steps that do.
- none of the metrics to use belongs to an artifact being filtered.
- one artifact has different values for the field. The error names the artifact
  and the metrics.
- several steps of the run supply the field, the criterion names none of them, and
  you did not pass `metrics`.
- an artifact was passed by its ID, and the steps that made it lead to different
  metrics. The error names the artifact.

If the metrics of the artifacts being filtered lack a field that other metrics
have, the filter selects nothing. This can happen after an earlier filter.

#### Preview thresholds

Set `passthrough_failures=True` in `params` to retain every input while
previewing the filter. Read `metadata["diagnostics"]["funnel"]` on the result to
see how many artifacts would survive after each criterion.

### Merge

Union multiple artifact streams into one. The output keeps the order of the streams
and of the artifacts in each stream, and an artifact that is supplied twice is in the
output twice. The operation routes IDs and loads no artifact. Before the result is
accepted or reused, the controller checks that each input is a recorded output of its
producer and that its stored row or file is unchanged. This reads the content of all
inputs once, in bounded memory.

```python
from artisan.operations.curator import Merge

# List format combines the streams into one input role.
pipeline.run(
    definition=Merge,
    name="merge",
    inputs=[output("branch_a", "results"), output("branch_b", "results")],
)
# Output role is always "merged": output("merge", "merged")
```

### IngestCSV

Import CSV files from disk as `CSVArtifact` objects:

```python
from artisan.operations.curator import IngestCSV

pipeline.run(definition=IngestCSV, name="ingest", inputs=["/data/a.csv", "/data/b.csv"])
# Output role: "csv" → output("ingest", "csv")
```

### IngestPipelineStep

Import accepted outputs from an explicit run in another pipeline's Delta Lake
store. Use `artisan.orchestration.list_runs` to discover source run IDs:

```python
from artisan.operations.curator import IngestPipelineStep

pipeline.run(
    definition=IngestPipelineStep,
    name="ingest_external",
    params={
        "source_delta_root": "/runs/other_pipeline/delta",
        "source_run_id": "other_pipeline_20260919_120000_a1b2c3d4",
        "source_step": 3,
        "include_prior_steps": True,  # optional: include existing steps 0 through 3
        "artifact_type": "csv",  # optional: filter by type
    },
)
```

Omit `include_prior_steps` to select only step 3. Both modes select the latest
attempt at each chosen position and import its accepted outputs, including
cached and passthrough results. Failed executions contribute no artifacts;
successful executions of a partial step do. The boundary must exist, and
selected pending or running attempts fail the import.

With `include_prior_steps=True`, the import combines outputs through the selected
step and removes duplicates. If step 0 produces A and B and step 1 filters to A,
importing only step 1 gives A; importing through step 1 gives A and B. Select the
final filter step alone when you want its surviving set.

Each invocation reads the source again, even when its parameters match an
earlier import. Restoring an already accepted destination step with `resume()`
restores that result; submit a new ingest step or run to observe source changes.
Imported artifacts become destination roots, with their immediate source run
and artifact identity in `metadata.imported_from`. Dynamic output roles are
named after each imported artifact's singular `artifact_type` (for example,
`"csv"` or `"metric"`), accessed on the completed `StepResult` via
`result.output(artifact_type)`. The execution's
`ingest_source` metadata records which source attempts contributed.

External file content is verified and copied into destination-owned storage.
`source_storage` and `source_files_root` configure local source reads
(`IngestPipelineStep` requires local storage and rejects remote store URIs;
omit `source_files_root` to use the source's sibling `files` directory). Once
the destination accepts the import, its artifacts no longer depend on the
source files remaining available.

Import preserves artifact content and does not rewrite embedded references.
For example, a config containing `{"$artifact": X}` still requires the exact
artifact X in the destination. Importing a CSV alongside that config creates a
new CSV identity, so it does not satisfy the reference to X. Unresolved required
references reject the import without publishing its outputs.

### ConsolidateAppendables

Each `AppendableArtifact` represents one independently addressed JSONL record
inside a shared JSONL file. When parallel workers write separate per-worker
JSONL files, `ConsolidateAppendables` copies every distinct record into one
combined file under `files_root/<step_number>/combined.jsonl` and emits
consolidated `AppendableArtifact` drafts pointing to the combined path. Because
an `AppendableArtifact`'s identity depends on its record ID, digest, and byte
size rather than its file location, consolidation preserves each record's
`artifact_id`:

```python
from artisan.operations.curator import ConsolidateAppendables
from artisan.operations.examples import AppendableGenerator

generated = pipeline.run(
    AppendableGenerator,
    name="generate_records",
    params={"count": 10, "num_files": 2, "seed": 42},
)
consolidated = pipeline.run(
    ConsolidateAppendables,
    name="consolidate",
    inputs={"records": generated.output("records")},
)
# Output role: "records" → consolidated.output("records")
```

### DeclareLineage

Declare directed `parents` → `children` provenance edges between two already
finalized artifact streams without creating new artifacts. The `children`
stream passes through unchanged under the `"children"` output role, and later
steps see the declared parent edges. `params={"pairing": ...}` is required
(`GroupByStrategy.ZIP`, `GroupByStrategy.NAME`, or
`GroupByStrategy.CROSS_PRODUCT`; `GroupByStrategy.ANCESTOR_DESCENDANT` and
`GroupByStrategy.COMMON_ANCESTOR` are rejected because `DeclareLineage` creates
lineage rather than consuming it):

```python
from artisan.operations.curator import DeclareLineage
from artisan.schemas import GroupByStrategy

linked = pipeline.run(
    DeclareLineage,
    name="link_streams",
    inputs={
        "parents": parents_step.output("datasets"),
        "children": children_step.output("datasets"),
    },
    params={"pairing": GroupByStrategy.NAME},
)
# Output role: "children" → linked.output("children")
```

---

## Testing

Test curator operations by passing `dict[str, pl.DataFrame]` inputs directly.
Mock the `artifact_store` when the operation queries it:

```python
from unittest.mock import Mock

import polars as pl

from example_ops.curators import TaggedMerge


def test_merge_combines_streams():
    """Test that merge combines artifact IDs from multiple streams."""
    inputs = {
        "stream_a": pl.DataFrame({"artifact_id": ["id_1", "id_2"]}),
        "stream_b": pl.DataFrame({"artifact_id": ["id_3"]}),
    }

    op = TaggedMerge()
    result = op.execute_curator(
        inputs=inputs,
        step_number=1,
        artifact_store=Mock(),
    )

    assert result.success
    assert set(result.passthrough["merged"]) == {"id_1", "id_2", "id_3"}
```

For operations that load artifact content (e.g., ingest operations), mock the
relevant `artifact_store` methods (`get_artifacts_by_type`, `load_metrics_df`,
etc.).

---

## Common pitfalls

| Problem | Cause | Fix |
|---------|-------|-----|
| `TypeError: OutputRole values must match outputs keys` | Declared `OutputRole(StrEnum)` values diverge from `outputs` keys | Match `OutputRole` values to `outputs` keys (or omit `OutputRole`) |
| `NotImplementedError` from `execute_curator` | Forgot to override the method | Implement `execute_curator` on your subclass |
| Empty `inputs` dict | Input role name mismatch | Check that `pipeline.run(inputs={...})` keys match what the operation expects |
| `ArtifactResult` with invalid drafts | Missing required content or inconsistent identity | Validate the draft's content; the framework supplies an omitted pipeline origin |
| `PassthroughResult` with invalid IDs | Passed artifact objects instead of ID strings | Use `artifact.artifact_id`, not the artifact itself |
| Store-bound operation uses the creator lifecycle | Operation overrides `execute_function()` | Implement `execute_curator()` for the curator contract; the configured runner still selects worker placement |

---

## Make the operation discoverable

List the curator's module path in your application package's
`__artisan_operations__` catalog so `artisan op list --load-module <app>` and
`artisan.registry.discover()` find it automatically while
`bootstrap_applications()` keeps worker startup lightweight. See
[Make the operation discoverable](writing-creator-operations.md#make-the-operation-discoverable).

---

## Verify

Run `SimpleMerge` from your installed application package in a temporary store.
The curated step should report five accepted outputs from its two input streams.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from artisan.operations.examples import DataGenerator
from artisan.orchestration import PipelineManager, StepStatus
from artisan.visualization import inspect_step
from example_ops.curators import SimpleMerge

with TemporaryDirectory() as directory:
    root = Path(directory)
    with PipelineManager.create(
        name="test_simple_merge",
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
    ) as pipeline:
        first = pipeline.run(DataGenerator, params={"count": 3, "seed": 42})
        second = pipeline.run(DataGenerator, params={"count": 2, "seed": 43})
        step = pipeline.run(
            SimpleMerge,
            inputs=[first.output("datasets"), second.output("datasets")],
        )
        assert step.status is StepStatus.SUCCEEDED, step.error
        assert step.output_roles == {"merged"}
        outputs = inspect_step(
            str(root / "delta"),
            step.step_number,
            pipeline_run_id=pipeline.config.pipeline_run_id,
        )
        assert outputs.height == 5
```

---

## Cross-references

- [Writing Creator Operations](writing-creator-operations.md) — three-phase
  creator operations
- [Operations Model](../concepts/operations-model.md) — execution model details
