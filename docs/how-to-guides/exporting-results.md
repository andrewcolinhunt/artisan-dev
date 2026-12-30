# Export Pipeline Results

Save accepted data and metrics from a completed run in `delta_root`, or
materialize known artifact IDs as files. For custom artifact
types, [load the application's trusted definitions](configuring-execution.md#load-application-definitions-in-every-process)
before opening its store.

## Choose a run and export a step

Use the same run ID for selection, inspection, and export. See
[run selection](inspecting-provenance.md#select-the-run-you-want-to-inspect) for
how accepted step outputs differ from artifact origin.

```python
from pathlib import Path

from artisan.orchestration import list_runs
from artisan.visualization import inspect_csv, inspect_pipeline

delta_root = "runs/delta"
runs = list_runs(delta_root)
run_id = runs.sort("started_at", descending=True)["pipeline_run_id"][0]
print(inspect_pipeline(delta_root, pipeline_run_id=run_id))

output_dir = Path("exported")
output_dir.mkdir(parents=True, exist_ok=True)

# Choose a data-producing step from the overview.
step_number = 0
data = inspect_csv(delta_root, step_number=step_number, pipeline_run_id=run_id)
data.write_csv(output_dir / f"step_{step_number}.csv")
```

The CSV combines accepted datasets, including cached and passthrough outputs,
with `_source` identifying their original names.
`inspect_csv` raises if no matching CSV artifacts exist. Run-scoped selection
uses the newest attempt at each logical step; a newer failed attempt does not
fall back to older successful outputs. To export a historical attempt, pass its
exact `step_run_id` to `inspect_csv`, `inspect_metrics`, or `inspect_arrays`.
Any run or step filters you also provide must agree with that attempt.

## Export metrics

Metric keys become columns, with nested keys flattened into names such as
`distribution.median`:

```python
from artisan.visualization import inspect_metrics

metrics = inspect_metrics(delta_root, pipeline_run_id=run_id)
metrics.write_parquet(output_dir / "metrics.parquet")
```

Add `step_number` or `step_name` to select one logical step. `inspect_metrics`
preserves exact unrounded values by default (`round_digits=None`) alongside the
leading identity columns `name`, `step`, `role`, `artifact_id`, and
`origin_step_number`; pass `round_digits=3` when you want rounded display
output. If a flattened metric key collides with one of those reserved columns,
`inspect_metrics` raises `ValueError` and directs you to
`read_metric_observations(..., layout="tidy")`.

For exact analysis tables with `artifact_id`, `role`, `origin_step_number`,
metadata columns, and unrounded `Float64`/`Int64` values, convert
`read_metric_observations` directly to a Polars DataFrame or use
[`project_lineage`](inspecting-provenance.md#project-multi-hop-lineage-into-a-polars-dataframe)
to join metrics with upstream and downstream lineage:

```python
import polars as pl

from artisan.visualization import OutcomeSelection, read_metric_observations

observations = read_metric_observations(
    delta_root,
    OutcomeSelection(pipeline_run_id=run_id, step_name="score", role="metrics"),
    [["distribution", "median"]],
    metadata_keys=["config_id", "seed"],
)
per_seed = observations.to_dataframe()
per_seed.write_parquet(output_dir / "metrics_exact.parquet")

# Aggregate across seeds explicitly in Polars rather than silently collapsing rows.
by_config = per_seed.group_by("meta.config_id").agg(
    pl.len().alias("n_seeds"),
    pl.col("distribution.median").mean().alias("mean_median"),
    pl.col("distribution.median").min().alias("min_median"),
)
```

## Export arrays

Use `inspect_arrays` to export `ArrayArtifact` (and registered `ArrayArtifact`
subclass) descriptors without reading binary Arrow payloads, then load
individual artifacts to convert or materialize them:

```python
from artisan.storage import ArtifactStore
from artisan.visualization import inspect_arrays

arrays = inspect_arrays(delta_root, pipeline_run_id=run_id)
arrays.write_parquet(output_dir / "arrays.parquet")

store = ArtifactStore(delta_root)
array_artifact = store.get_artifact(arrays["artifact_id"][0])
table = array_artifact.to_polars()  # or .to_arrow(), .to_numpy(), .to_coo()
arrow_path = array_artifact.materialize_to(str(output_dir))
```

Pass `step_number`, `step_run_id`, `array_name`, or `artifact_type` to filter
the descriptor table. Use Parquet for the descriptor table to preserve list
columns such as `shape` and `axis_types`. On a hydrated `ArrayArtifact`:

- `.to_numpy()` returns a dense NumPy array (pass `masked=True` for a
  `numpy.ma.MaskedArray` when null entries are present).
- `.to_coo()` returns sparse `(indices, values)` NumPy arrays.
- `.to_polars()` returns a Polars DataFrame preserving closed `pl.Enum`
  categories, and `.to_arrow()` returns a `pyarrow.Table`.
- `.materialize_to(str(output_dir))` writes a self-describing Arrow IPC file
  with embedded `artisan.array` descriptor metadata.

## Evaluate recorded metrics in Polars

Use `read_metric_schema` and `read_metric_observations` (or run-scoped
`inspect_metrics`) when a threshold decision needs exact unrounded numbers and
accepted artifact membership. Select one run, step name, and output role.
Within that run, a name alone selects the current attempt at the highest
matching logical step number. Add `step_number` to require that position, or
pass an exact `step_run_id` to inspect a historical attempt.

The following continues the selected-store example above. Replace the step,
role, metric path, and threshold with those declared by your application:

```python
import polars as pl

from artisan.visualization import (
    OutcomeSelection,
    read_metric_observations,
    read_metric_schema,
)

selection = OutcomeSelection(
    pipeline_run_id=run_id,
    step_name="measure",
    step_number=1,
    role="metrics",
)
schema = read_metric_schema(delta_root, selection)
obs = read_metric_observations(
    delta_root,
    selection,
    metric_paths=[["score"]],
    metadata_keys=["case"],
).to_dataframe()

passing = obs.filter(pl.col("score") >= 0.8)
pass_rate = passing.height / obs.height if obs.height else 0.0
passing.write_parquet(output_dir / "passing.parquet")
```

Check the step's execution status (`run_status`) and row counts alongside your
threshold check. Missing or null metric values should be inspected explicitly
(`pl.col("score").is_null()`) before computing a pass rate. Each row represents
one accepted metric artifact in the selected attempt and role; cached and
passthrough artifacts retain their original `origin_step_number`.

## Compare runs paired by metadata key

Join run-scoped `read_metric_observations(...).to_dataframe()` tables in Polars
on their shared correspondence metadata key (`meta.<key>`). Continuing the
example above, supply a candidate run ID where each metric artifact carries a
`case` metadata key identifying its subject:

```python
import polars as pl

from artisan.visualization import OutcomeSelection, read_metric_observations

candidate = OutcomeSelection(
    pipeline_run_id="<candidate run ID>",
    step_name="measure",
    step_number=1,
    role="metrics",
)
base_df = read_metric_observations(
    delta_root,
    selection,
    metric_paths=[["score"]],
    metadata_keys=["case"],
).to_dataframe()
cand_df = read_metric_observations(
    delta_root,
    candidate,
    metric_paths=[["score"]],
    metadata_keys=["case"],
).to_dataframe()

paired = base_df.join(
    cand_df, on="meta.case", how="inner", suffix="_cand"
).with_columns((pl.col("score_cand") - pl.col("score")).alias("delta_score"))
summary = paired.select(
    pl.len().alias("matched_pairs"),
    pl.col("delta_score").mean().alias("mean_delta_score"),
)
unmatched_base = base_df.join(cand_df, on="meta.case", how="anti")
unmatched_cand = cand_df.join(base_df, on="meta.case", how="anti")
paired.write_parquet(output_dir / "comparison.parquet")
```

For multi-seed or multi-factor studies, pass multiple metadata keys (for
example, `metadata_keys=["config_id", "seed"]`) and join on
`["meta.config_id", "meta.seed"]`. Check duplicate keys, unmatched rows
(`how="anti"`), and per-case regressions alongside the mean delta.

## Materialize an artifact by ID

Use `ArtifactStore` to load known IDs and write their content. Find accepted
IDs with `inspect_membership` or through
[provenance queries](inspecting-provenance.md).

```python
from artisan.storage import ArtifactStore

store = ArtifactStore(delta_root)
artifact = store.get_artifact("<artifact ID>", artifact_type="csv")
if artifact is None:
    raise ValueError("Artifact ID was not found in the selected store")
path = artifact.materialize_to(str(output_dir))
```

`artifact_type` checks that the stored type matches what you expect. Omit it
when the type is unknown. The store loads content by default. Keep hydration
enabled when you need to materialize embedded content.

For several known IDs:

```python
artifacts = store.get_artifacts_by_type(artifact_ids, artifact_type="csv")
for artifact in artifacts.values():
    artifact.materialize_to(str(output_dir))
```

`store.provenance.load_artifact_ids_by_type(..., step_numbers=[...])` filters
**first-origin steps across runs**. It is useful for origin analysis, but does
not select the accepted outputs of a run's cached or passthrough step. Use the
run-scoped table export above when you want everything that step accepted.

## Inspect physical storage when diagnosing a store

A raw Delta read bypasses Artisan's logical-completion filtering and integrity
checks. It can reveal rows from incomplete or abandoned commits. Use it to
investigate physical storage, not to determine which results a run accepted.

```python
import polars as pl
from artisan.schemas import TablePath

physical_rows = pl.read_delta(f"{delta_root}/{TablePath.ARTIFACT_INDEX.value}")
```

A manual join with a completion table is not a substitute for the supported
readers' ownership and integrity checks. See
[Storage and Delta Lake](../concepts/storage-and-delta-lake.md) for logical
commits, and [Debug a Recorded Execution](debugging-executions.md) for execution
diagnostics.

## Verify the export

Check the written table against the selected data:

```python
import polars as pl

exported = pl.read_csv(output_dir / f"step_{step_number}.csv")
assert exported.height == data.height
assert "_source" in exported.columns
```

CSV consumers can infer different data types on import. Use Parquet when you
need to preserve the DataFrame schema.

## Related guides

- [Inspect Pipeline Results and Provenance](inspecting-provenance.md) — run
  selection, lineage, and timing.
- [Exploring Results](../tutorials/01-getting-started/02-exploring-results.ipynb) —
  a runnable introduction to inspection.
- [Python API](../reference/python-api.md) — public reader and store entry points.
