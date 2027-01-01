# Inspect Pipeline Results and Provenance

Select a run, inspect its accepted outputs, and trace how artifacts relate to
one another. These recipes assume a populated local `delta_root`.

If the store contains application-defined artifact types, load their trusted
registration modules before reading it. See
[application loading](configuring-execution.md#load-application-definitions-in-every-process).

See [Provenance System](../concepts/provenance-system.md) for the distinction
between execution history and artifact lineage.

## Select the run you want to inspect

A store can contain many runs, each with steps numbered from zero. List the runs
first, then keep one run ID throughout your inspection:

```python
from artisan.orchestration import list_runs
from artisan.visualization import inspect_pipeline, inspect_step, inspect_metrics

delta_root = "runs/delta"
runs = list_runs(delta_root)
print(runs)

# Choose the most recently started run, or replace this with a listed run ID.
run_id = runs.sort("started_at", descending=True)["pipeline_run_id"][0]
print(inspect_pipeline(delta_root, pipeline_run_id=run_id))
print(inspect_step(delta_root, step_number=0, pipeline_run_id=run_id))
```

While building a pipeline, obtain this ID from
`pipeline.config.pipeline_run_id`.

Suppose a run reuses three datasets at step 2 that were first created at step 0
of an older run. A run-scoped query at step 2 shows those three datasets. Their
`origin_step_number` remains 0. When an artifact has no recorded pipeline
origin, the query still shows its current step and returns `null` for the origin.

`inspect_pipeline` defaults to the run with the most recently updated step
attempt. This can differ from the most recently started run shown first by
`list_runs`. Omitting `pipeline_run_id` and `step_run_id` from `inspect_step`,
`inspect_metrics`, `inspect_csv`, or `inspect_arrays` queries artifacts across
runs, and a step filter means their first origin step. Pass the run ID
explicitly when comparing a step's status with its outputs.

Run-scoped queries select the newest attempt at each step. A failed, cancelled,
skipped, or unfinished retry has no accepted outputs; an earlier success is not
used as a fallback. Partial results include only accepted successful outputs.
An older execution contributes only when the selected attempt explicitly reuses it.

The `produced` column in `inspect_pipeline` counts distinct accepted artifacts by
type. In a `Filter` preview, it includes artifacts passed through even if they
failed the criteria. The filter's `total_passed` diagnostic counts the artifacts
that met the criteria.

To inspect a particular attempt, retain its `StepResult.step_run_id` and pass it
as `step_run_id` to `inspect_step`, `inspect_metrics`, `inspect_csv`, or
`inspect_arrays`. For example, given a saved `previous_result` from step 0:

```python
historical_metrics = inspect_metrics(
    delta_root, step_run_id=previous_result.step_run_id
)
```

This selector includes historical attempts. Any supplied run or step must match
the selected attempt; unknown or inconsistent selectors raise `ValueError`.

The inspection helpers read accepted, integrity-checked results. Raw Delta
queries inspect physical rows and can include incomplete writes; see
[Storage and Delta Lake](../concepts/storage-and-delta-lake.md).

## Read metrics and data

`inspect_metrics` returns a flattened Polars DataFrame with leading identity
columns (`name`, `step`, `role`, `artifact_id`, and `origin_step_number`),
strips trailing `_metrics` from `name`, omits artifact metadata, and preserves
exact unrounded floats by default (`round_digits=None`; pass an integer only
when rounding for display):

```python
# All metrics accepted by this run (exact unrounded floats by default).
metrics = inspect_metrics(delta_root, pipeline_run_id=run_id)

# Metrics at one logical step, rounded to 4 decimal places for display.
metrics_at_step = inspect_metrics(
    delta_root, step_number=2, pipeline_run_id=run_id, round_digits=4
)
```

For explicit `metadata_keys` columns, strict numeric path validation, tidy
layout, or per-path status/reason columns, read one step role with
`read_metric_observations` and convert it with `.to_dataframe()`:

```python
from artisan.visualization import OutcomeSelection, read_metric_observations

observations = read_metric_observations(
    delta_root,
    OutcomeSelection(pipeline_run_id=run_id, step_name="score", role="metrics"),
    [["distribution", "median"], ["summary", "row_count"]],
    metadata_keys=["config_id", "seed"],
)

# Exact unrounded Float64/Int64 columns; raises OutcomeSelectionError if unavailable.
exact_wide = observations.to_dataframe()
exact_tidy = observations.to_dataframe(layout="tidy")
```

Pass `include_status=True` in wide layout to include per-path `<path>__status`
and `<path>__reason` columns, or `allow_unavailable=True` to receive an empty
schema-valid DataFrame when the step has no accepted population.

Read stored CSV content with `inspect_csv`. A step query concatenates matching
datasets and adds `_source` to identify each artifact's name:

```python
from artisan.visualization import inspect_csv

data = inspect_csv(delta_root, step_number=0, pipeline_run_id=run_id)
```

Use `name="dataset_00000"` to read the first match by original name. If names
repeat, select by artifact ID when exporting. Use `inspect_step` to check
available names and types.

Inspect `ArrayArtifact` (and registered `ArrayArtifact` subclass) shapes,
layouts, dtypes, and axis metadata without scanning binary Arrow payloads using
`inspect_arrays`:

```python
from artisan.storage import ArtifactStore
from artisan.visualization import inspect_arrays

arrays = inspect_arrays(delta_root, pipeline_run_id=run_id)
array_art = ArtifactStore(delta_root).get_artifact(arrays["artifact_id"][0])
```

Use `array_art.to_numpy()` (or `.to_coo()` for sparse layouts),
`.to_polars()`, or `.to_arrow()` after loading a specific artifact. See
[Export Pipeline Results](exporting-results.md) to save these tables or
materialize individual artifacts.

## Visualize a selected run

A macro graph shows steps and their output roles. A micro graph includes
artifacts and derivation edges:

```python
from artisan.visualization import build_macro_graph, build_micro_graph

build_macro_graph(delta_root, pipeline_run_id=run_id)
build_micro_graph(delta_root, pipeline_run_id=run_id, max_step=2)
```

Both render inline in Jupyter when Graphviz is installed. To save a graph:

```python
from artisan.visualization import render_micro_graph

macro = build_macro_graph(delta_root, pipeline_run_id=run_id)
macro.render(filename="pipeline", format="svg")
render_micro_graph(
    delta_root,
    output_path="provenance",
    format="svg",
    max_step=2,
    pipeline_run_id=run_id,
)
```

Grey boxes represent executions; blue boxes represent artifacts. Execution
arrows show consumption and production. Orange arrows show artifact derivation;
dashed arrows mark backward or passthrough connections.

### Step through a single-run store

Use the notebook stepper or automatic frame exporter in a store containing one
run. Artisan captures the graph data once for all the frames and uses origin
steps across the store. Display those frames in Jupyter with the stepper.

```python
from artisan.visualization import display_provenance_stepper

display_provenance_stepper(delta_root)
```

For a multi-run store, generate frames by calling `render_micro_graph` with the
same `pipeline_run_id` and successive `max_step` values. This keeps reused
artifacts at the selected run's logical steps.

## Trace an artifact's lineage

Lineage methods traverse the committed artifact graph across runs; a run selection
does not restrict them.

```python
from artisan.storage import ArtifactStore

store = ArtifactStore(delta_root)
artifact_id = "<artifact ID to trace>"

parents = store.provenance.get_direct_ancestors(artifact_id)
ancestor_ids = store.provenance.get_ancestor_ids(artifact_id)
metric_ids = store.provenance.get_descendant_ids(artifact_id, descendant_type="metric")
```

The descendant query follows reachable derivations across steps and runs.
Transitive queries include ancestry projected across discarded composite
intermediates. A type filter selects which IDs to return and still follows
edges through other artifact types.

To keep the roles on direct relations, continue with the same store and artifact:

```python
edges = store.provenance.load_direct_edges_df({artifact_id}, include_roles=True)
```

This includes direct parents without an origin step, such as externally
referenced artifacts. The same target content ID can occur in several
executions, and each execution that recorded a relation has a row for it. Pass
`execution_ids` from authoritative run or attempt membership to restrict the
result to those producers. An empty execution selection returns no edges. Use
`load_edges_df` for a graph scoped by both endpoints' origin steps.

To load directly associated metrics as artifact objects:

```python
metrics_by_source = store.get_associated({artifact_id}, associated_type="metric")
```

To compare two artifacts:

```python
ancestors_a = set(store.provenance.get_ancestor_ids(artifact_a_id))
ancestors_b = set(store.provenance.get_ancestor_ids(artifact_b_id))
shared = ancestors_a & ancestors_b
```

### Batch membership and multi-hop traversal

For an entire cohort, avoid calling `get_ancestor_ids` or `get_descendant_ids`
in a Python loop. Use run-scoped membership and single-scan batch traversal
instead:

```python
# Authoritative run-scoped membership with exact roles and step names.
membership = store.provenance.load_accepted_membership_df(
    pipeline_run_id=run_id,
    step_names=["transform"],
)
anchor_ids = membership["artifact_id"]

# Single-scan batch walks returning:
#   trace_ancestors_df:   [artifact_id, ancestor_id, ancestor_type, min_hops]
#   trace_descendants_df: [artifact_id, descendant_id, descendant_type, min_hops]
ancestors = store.provenance.trace_ancestors_df(anchor_ids)
metrics = store.provenance.trace_descendants_df(
    anchor_ids,
    descendant_type="metric",
    stop_at_types=("csv",),
)
```

`stop_at_types` records nodes of those types if reached, then stops expanding
past them—letting a forward walk traverse intermediate outputs into 2-hop
metrics without crossing into downstream child entities. Both
`load_accepted_membership_df` and `trace_*_df` work identically on live stores
and portable `PublicationExport.open_store()` bundles.

### Project multi-hop lineage into a Polars DataFrame

Use `project_lineage` to assemble an anchor step, upstream ancestors, and
downstream metrics into one exact Polars DataFrame inside a single read scope:

```python
import polars as pl

from artisan.provenance import (
    AncestorSpec,
    AnchorSpec,
    DescendantSpec,
    project_lineage,
)
from artisan.storage import ArtifactStore

store = ArtifactStore(delta_root)
table = project_lineage(
    store,
    anchor=AnchorSpec(
        pipeline_run_id=run_id,
        step_name="refold",
        metadata_keys=["config_id", "seed"],
    ),
    ancestors={
        "config": AncestorSpec(
            step_name="make_config",
            include_name=True,
            metadata_keys=["condition"],
        ),
        "design": AncestorSpec(step_name="design", include_name=True),
    },
    descendants={
        "pred": DescendantSpec(
            step_name="refold_score",
            artifact_type="metric",
            stop_at_types=("csv",),
        ),
        "rmsd": DescendantSpec(
            step_name="alignment_rmsd",
            artifact_type="metric",
            edge_source_role="mobile",
        ),
    },
)
```

Key guarantees and emitted columns of `project_lineage`:

- **Column names:** Anchor columns are unprefixed: `artifact_id`,
  `artifact_type`, `role`, `step_number`, `step_name`, `origin_step_number`,
  `original_name` (when `anchor.include_name=True`, the default), and
  `meta::<key>` for `anchor.metadata_keys`. Each ancestor or descendant hop
  adds `<alias>::artifact_id`, `<alias>::original_name` (when
  `include_name=True`), `<alias>::step_number` and `<alias>::step_name` (when
  `include_step=True`), `<alias>::meta::<key>`, and flattened metric columns
  (`<alias>::<metric_key>` or `<alias>::<metric_key>__json`).
- **Passthrough steps and pre-admission `file_ref`s:** Passthrough curators
  (`Filter`, `Merge`) preserve `artifact_id` and `origin_step_number` without
  creating a new artifact or self-edge, so targeting the passthrough's
  producing step as an `AncestorSpec` from the passthrough anchor returns
  `null`. Similarly, `FileRefArtifact` inputs registered from raw paths before
  an `IngestCSV` step have no step output row, so targeting a step on
  `AncestorSpec` returns `null`; omit step selectors
  (`AncestorSpec(artifact_type="file_ref")`) or use
  `store.provenance.get_direct_ancestors` / `get_direct_descendants` (singular;
  `get_direct_descendants_map` for batch mappings) / `artisan provenance`.
- **Fail-fast cardinality:** Projections default to `multi="error"` and raise
  `LineageAmbiguityError` naming the alias, offending anchors, and conflicting
  `(step_number, step_name, role)` matches whenever an anchor resolves to more
  than one target. Disambiguate with `step_name`, `step_number`, `role`,
  `edge_source_role`, or `edge_target_role`, or opt into `multi="rows"` (expand
  one row per match) or `multi="list"` (aggregate IDs into list columns).
- **Coverage preservation:** Left joins keep anchors even when an ancestor or
  descendant match is absent.
- **Exact replicate-level metrics:** Metric hops preserve unrounded `Float64`,
  `Int64`, `Boolean`, and `String` columns (converting non-finite floats to
  `null` and JSON-encoding compound lists/dicts under `{alias}::{key}__json`).

Aggregate across seeds or replicates explicitly in Polars so reduction choices
stay visible:

```python
per_design = table.group_by(["design::artifact_id", "config::meta::condition"]).agg(
    pl.len().alias("n_replicates"),
    pl.col("pred::confidence").mean().alias("mean_confidence"),
    pl.col("rmsd::backbone_rmsd").min().alias("min_rmsd"),
)
```

### Find the settings behind a result

`read_history` lists the accepted outputs of every run in one store, with the
settings recorded for the step that accepted each one:

```python
from artisan.visualization import read_history

history = read_history(delta_root, operation="DataTransformer", params={"seed": 3})
```

`params` holds the step's own parameters, `called_params` the fixed parameters
of its composite or configured inner calls, and `other_settings` the rest of the
recorded definition, such as versions, tools and grouping. All are JSON text.
Names are as recorded and can differ between versions of an operation. Compare
all three, with `operation`, before calling two results' settings equal. These
columns do not cover installed software: two runs that differ only in their
environment look equal here. A
nested `params` filter value must be complete, as recorded. `produced` is false
when the step passed an input through, and `reused_from` (together with
`reused_from_step_number`) identifies the run and step that first executed a
reused result — including same-run cache hits. When a `step_name` repeats in a
resumed run, `read_history`, `inspect_membership`, `inspect_metrics`,
`inspect_csv`, and `inspect_arrays` default to the highest `step_number`; pass
`all_steps=True` to include earlier matching steps.

To set the settings of every ancestor beside a result, join lineage IDs to the
rows that produced them:

```python
made = (
    read_history(delta_root)
    .filter(pl.col("produced"))
    .select("artifact_id", "operation", "params", "called_params", "other_settings")
    .unique()
)
settings = table.join(
    made, left_on="design::artifact_id", right_on="artifact_id", how="left"
)
```

This finds settings from any run in the store. If equal content was made with
different settings, each set appears as its own row. From the command line, use
`artisan provenance <artifact_id> --delta-root ...` for neighborhood walks.

### Inspect a limited neighborhood

When you need the edges near an artifact, continue with the same store and
artifact ID and set the maximum number of hops.

```python
from artisan.provenance import provenance_edges

neighborhood = provenance_edges(delta_root, artifact_id, depth=2)
print(neighborhood.artifact_type, neighborhood.original_name)
print(neighborhood.edges)
print(neighborhood.truncated)
```

Each edge entry includes `source_artifact_type`, `source_original_name`,
`target_artifact_type`, and `target_original_name` alongside the artifact IDs
(unregistered custom artifact types still report `artifact_type` and set
`original_name` to `None`). Use `direction="forward"` for descendants. `truncated=True` means the walk
stopped at the depth limit with unvisited neighbors. The reader loads the full
directional adjacency before walking, so reducing depth limits the walk and
returned neighborhood.

### Look up origin metadata

Use origin queries to find where content was first recorded:

```python
artifact_type = store.get_artifact_type(artifact_id)
origin_step = store.provenance.get_artifact_step_number(artifact_id)

# Metrics first recorded at these origin step numbers, across all runs.
metric_ids = store.provenance.load_artifact_ids_by_type("metric", step_numbers=[2, 3])
```

These IDs do not describe the accepted outputs of step 2 or 3 in `run_id`.
For that task, use the run-scoped inspection helpers above.

## Diagnose failures and timing

Start with the selected run's status, then retrieve the details of its failures:

```python
from artisan.visualization import inspect_failures

print(inspect_pipeline(delta_root, pipeline_run_id=run_id))
failures = inspect_failures(delta_root, pipeline_run_id=run_id)
print(failures)
```

The `error` column of `inspect_pipeline` is a shortened summary. The failure
report has the full error text. Its `scope` column says whether a row describes a
failed `execution`, failed `unit`s that have no execution record (listed in
`units`), or the `step` itself.

Rows with `execution` scope also include the execution ID and any error code,
recovery hint, and log location. Use the execution ID to [inspect command
evidence or replay the execution](debugging-executions.md).

With `pipeline_run_id`, the report covers the current attempt of each step number.
A step that you submit again after `resume()` gets a new number, so the original
failure stays in the report. Without a run ID, the report is a history of every
attempt in every run in the store.

For phase-level timing:

```python
from artisan.visualization import PipelineTimings

timings = PipelineTimings.from_delta(delta_root, pipeline_run_id=run_id)
timings.step_timings()
timings.execution_timings(step_number=1)
timings.execution_stats(step_number=1)
timings.plot_execution_stats()
```

Run-scoped execution timing includes work actually performed for that run.
Cached outputs remain visible in results and provenance, but their historical
execution duration is excluded. Execution rows report outer unit durations and
the seconds spent in each phase, summed over the unit's `invocations`.

## Check unexpected results

- If a step looks different from the overview, check that both calls use the
  same run ID.
- If metrics are empty, inspect the step's artifact types before assuming it
  produced metrics.
- If lineage is unexpected, check the operation's `derives_from` contract and
  exact mappings in `ArtifactResult.lineage`. Missing required declarations
  fail execution; explicitly declared roots intentionally have no parents.
- If a graph is too large, narrow `max_step` or trace one artifact in code.
- If the stepper fails to render, use a Jupyter environment with `ipywidgets`
  and Graphviz installed.

## Related guides

- [Exploring Results](../tutorials/01-getting-started/02-exploring-results.ipynb)
  introduces the readers with a runnable pipeline.
- [Provenance Graphs](../tutorials/08-analysis/01-provenance-graphs.ipynb) walks
  through graph interpretation.
- [Python API](../reference/python-api.md) points to supported imports and
  source docstrings for reader arguments and return values.
