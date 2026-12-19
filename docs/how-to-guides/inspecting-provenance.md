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

Metric keys become columns, including flattened nested keys such as
`distribution.median`:

```python
# All metrics accepted by this run.
metrics = inspect_metrics(delta_root, pipeline_run_id=run_id)

# Metrics at one logical step, with display rounding.
metrics_at_step = inspect_metrics(
    delta_root, step_number=2, pipeline_run_id=run_id, round_digits=4
)
```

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
executions. Pass `execution_ids` from authoritative run or attempt membership
to restrict the result to those producers. An empty execution selection returns
no edges. Use `load_edges_df` for a graph scoped by both endpoints' origin steps.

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

### Inspect a limited neighborhood

When you need the edges near an artifact, continue with the same store and
artifact ID and set the maximum number of hops.

```python
from artisan.provenance import provenance_edges

neighborhood = provenance_edges(delta_root, artifact_id, depth=2)
print(neighborhood.edges)
print(neighborhood.truncated)
```

Use `direction="forward"` for descendants. `truncated=True` means the walk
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

Start with the selected run's status, then retrieve failed execution details:

```python
from artisan.visualization import inspect_failures

print(inspect_pipeline(delta_root, pipeline_run_id=run_id))
failures = inspect_failures(delta_root, pipeline_run_id=run_id)
print(failures)
```

The failure report includes execution IDs, error codes, recovery hints, and log
locations. Use an execution ID to [inspect command evidence or replay the
execution](debugging-executions.md).

For phase-level timing:

```python
from artisan.visualization import PipelineTimings

timings = PipelineTimings.from_delta(delta_root, pipeline_run_id=run_id)
timings.step_timings()
timings.execution_timings(step_number=1)
timings.plot_steps()
```

Run-scoped execution timing includes work actually performed for that run.
Cached outputs remain visible in results and provenance, but their historical
execution duration is excluded. Creator execution rows report outer unit
durations and any recorded phase durations under `invocations`.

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
