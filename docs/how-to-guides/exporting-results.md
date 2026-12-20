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

Add `step_number` to select one logical step. This display-oriented helper
rounds floats to 3 decimals by default; pass `round_digits=None` to disable
rounding while keeping its display schema.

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

## Assess recorded metrics without display rounding

Use `assess_outcomes` when a threshold decision needs the original numbers and
exact artifact references. Select one run, step name and output role. Within
that run, a name alone selects the current attempt at the highest matching
logical step number. Add `step_number` to require that position. To inspect an
exact attempt, pass its `step_run_id`. The run ID, name and any supplied step
number must match that attempt.

The following continues the selected-store example above. Replace the step,
role and criterion with those declared by your application:

```python
from artisan.visualization import (
    AssessmentCheck,
    AssessmentSpec,
    OutcomeSelection,
    assess_outcomes,
)

selection = OutcomeSelection(
    pipeline_run_id=run_id,
    step_name="measure",
    step_number=1,
    role="metrics",
)
criteria = AssessmentSpec(
    label="Recorded score at least 0.8",
    checks=[
        AssessmentCheck(
            check_id="minimum_score",
            metric_path=["score"],
            operator="ge",
            threshold=0.8,
        )
    ],
)
assessment = assess_outcomes(delta_root, selection, criteria)
print(assessment.assessment_status)
(output_dir / "assessment.json").write_text(
    assessment.model_dump_json(indent=2), encoding="utf-8"
)
```

Check the report's execution status and coverage alongside its assessment.
Missing or invalid required measurements make an assessment incomplete, even
when all evaluated values pass. An empty population remains unassessed. A
count-only criterion tests the number of accepted artifacts; it does not prove
that the intended upstream cases produced them.

Use [complete evidence exports](exporting-evidence.md) to save this report or
the comparison below with a schema and verifiable completion manifest.

Each observation is a unique accepted artifact in the selected attempt and
role; identical outputs can share an identity. Cached and passthrough artifacts
retain their origin. A partial execution can pass assessment without establishing
that the whole workflow succeeded.

The report returns the resolved attempt ID. Supply that `step_run_id` in
`OutcomeSelection` to inspect the same attempt later. Current selection can
resolve to a failed retry with no available population. Check the recorded
cancellation status for separate evidence about workload closure.

Save the normalized criteria and report together. Their fingerprints detect
changes but cannot restore deleted source records or supply an atomic store
snapshot. To read observations without applying a criterion, pass the same
`OutcomeSelection` to `read_metric_observations` with explicit metric paths
and metadata keys. It preserves JSON integers and unrounded decoded floats; clients handling
large integers must parse them without losing precision.

## Compare the same declared cases

Select both runs and declare how their cases match. Each side uses
`OutcomeSelection`, so you can select by name, require a position or specify an
exact attempt. Continuing the assessment example, supply a second run ID. Each
metric artifact must have a `case` metadata key identifying its subject:

```python
from artisan.visualization import (
    ComparisonMetric,
    ComparisonSpec,
    MetadataKeyMatch,
    compare_runs,
)

candidate = OutcomeSelection(
    pipeline_run_id="<candidate run ID>",
    step_name="measure",
    step_number=1,
    role="metrics",
)
comparison = compare_runs(
    delta_root,
    baseline=selection,
    candidate=candidate,
    spec=ComparisonSpec(
        label="Score change for matching cases",
        matching=MetadataKeyMatch(key="case"),
        metrics=[
            ComparisonMetric(
                metric_id="score",
                metric_path=["score"],
                direction="higher",
                measurement_id="score",
                measurement_version="1",
                unit="unitless",
                absolute_tolerance=0,
            )
        ],
        assessment=criteria,
    ),
)
(output_dir / "comparison.json").write_text(
    comparison.model_dump_json(indent=2), encoding="utf-8"
)
```

Verify that both runs use the declared measurement, version, and unit. These
fields record your comparison criteria. Artisan checks artifact identity and
exact case keys, treating integers and strings as distinct. Duplicate keys
make correspondence ambiguous and suppress numeric comparison.

To pair multi-seed or multi-factor populations 1:1 without collapsing seeds or
inventing concatenated string keys, pass up to 5 metadata keys to
`MetadataKeyMatch(keys=...)`:

```python
matching = MetadataKeyMatch(keys=["config_id", "seed"])
```

Composite keys preserve exact element types (for example, `["cfg-1", 401]` is
distinct from `["cfg-1", "401"]`) and keep the same strict duplicate-key
ambiguity refusal. When no shared key exists, use `ExplicitPairsMatch` with
known artifact IDs and unique case labels.

Read pair coverage, unmatched cases and regressions before interpreting a mean
delta. A better mean can contain regressions. Missing numeric values remain
incomparable pairs, with separate numeric coverage. The optional assessment
uses each complete selected role, including its unmatched observations.
Neither matching labels nor equal redacted diagnostics establish that the
runs had identical inputs or that a configuration change caused the result.

These readers load the complete selected populations. Python, CLI and MCP
inspection offer size-limited summaries and detail pages for the same reports;
see [local inspection](inspecting-evidence.md) for discovery, paging and error
handling. Response limits do not reduce the population assessed or compared.

## Materialize an artifact by ID

Use `ArtifactStore` to load known IDs and write their content. Find IDs in
recorded operation inputs, provenance queries, or
[local evidence inspection](inspecting-evidence.md).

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
