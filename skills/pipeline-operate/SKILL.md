---
name: pipeline-operate
description: Inspect existing Artisan runs, diagnose failures, trace provenance, evaluate cohorts, compare runs, or replay executions. Use for questions such as "what happened?", "why did this miss cache?", "why did this fail?", or "did this change improve the result?". Use the authoring skills for creating artifacts, operations, composites, or pipelines.
---

# Operate an Artisan Pipeline

Answer directly from the selected store and run evidence using the ergonomic
`artisan` CLI and Python/Polars readers. Never create or resume
`PipelineManager` merely to inspect an existing store.

## Essential Boundaries

1. **Always distinguish accepted membership from artifact origin.**
   A `Filter` passthrough step or a cached step at a shifted step number accepts
   artifacts whose `origin_step_number` belongs to an earlier step or another
   run.
   - **Never** compute cohort counts or pass rates from unscoped `artifacts/index`
     scans or unscoped `inspect_metrics(delta_root, step_number=N)` calls.
   - **Always** use run-scoped readers: `inspect_membership(root, pipeline_run_id=...)`,
     `inspect_metrics(delta_root, pipeline_run_id=..., step_name=...)`, or
     `read_metric_observations(delta_root, OutcomeSelection(pipeline_run_id=..., step_name=..., role=...))`.
2. **Preserve exact precision.** `inspect_metrics()` returns exact unrounded
   floats by default (`round_digits=None`), and `read_metric_observations()`
   reads exact unrounded JSON values. Do not round before threshold checks or
   aggregations.
3. **Keep scopes distinct.** `inspect_failures()` separates `scope="execution"`
   (has `execution_run_id` and `log`) from `scope="unit"` (failed/stopped units
   without an execution, listed in `units`) and `scope="step"`.
4. **Live store vs. read-only `PublicationExport`.** Detect portable bundles
   with `is_publication_export(path)` (checks for root `inspection.json`). Live
   Delta readers reject read-only bundles; use the `PublicationExport` workflow
   below instead.

---

## Ergonomic CLI Commands

Every store-reading command accepts `--delta-root <path>` (or `ARTISAN_DELTA_ROOT`)
and `--json` for structured output (pass repeatable `--load-module <pkg>` if a
store contains custom domain artifact types):

| Need | Command |
| --- | --- |
| List runs (newest first) | `artisan runs --delta-root <root> [--json]` |
| Run & step status (compact table, or full JSON) | `artisan status --delta-root <root> [--run <run_id>] [--json]` |
| Failure report (full text with `--json`) | `artisan failures --delta-root <root> [--run <run_id>] [--json]` |
| Inspect one execution (commands, tool output, callbacks) | `artisan execution inspect <exec_id> --delta-root <root> [--json]` |
| Explain why a step missed cache | `artisan reuse <run_id> --delta-root <root> [--step <name_or_num>] [--json]` |
| Walk provenance edges (includes types & original names) | `artisan provenance <artifact_id> --delta-root <root> [--direction backward\|forward] [--depth 3] [--json]` |
| Discover / inspect operations | `artisan op list [--kind ...] [--query ...] [--json]` / `artisan op describe <name> [--params '{...}'] [--json]` |
| Replay one execution locally | `artisan execution replay <exec_id> --delta-root <root> --debug-root <dir> [--operation MODULE:CLASS] [--worker-manifest <pixi.toml> [--worker-env <name>] [--extra-package <dir>]] [--allow-code-change] [--json]` |
| Modal remote call control | `artisan modal status --delta-root <root> [--run <run_id>]` / `artisan modal cancel --delta-root <root> --run <run_id>` |
| Store recovery / repair / GC | `artisan store repair --delta-root <root> --staging-root <dir> [--apply]` / `artisan store abandon-step --delta-root <root> --staging-root <dir> --step-run-id <id> --confirm-terminated --reason <text>` / `artisan store gc --delta-root <root> [--dry-run] [--vacuum] [--json]` |

---

## Direct Python / Polars Readers

### 1. Runs, Step Status, and Parameter History

```python
from artisan.orchestration import list_runs, run_status
from artisan.visualization import inspect_pipeline, read_history

# pipeline_run_id, run_name, step_count, status, has_failures, started_at, ended_at
runs = list_runs(delta_root)

# RunStatus: .run_name, .status, .has_failures, .steps (list of RunStepStatus with
# .step_name, .step_number, .status, .skip_reason, .step_run_id, .reused_units, .cache_reuse)
status = run_status(delta_root, run_id)
overview = inspect_pipeline(delta_root, pipeline_run_id=run_id)

# Compare recorded step settings between two runs
# (also includes reused_from and reused_from_step_number for cross-run and same-run cache hits)
hist = (
    read_history(delta_root, pipeline_run_id=run_id)
    .select(
        "step_number",
        "step_name",
        "operation",
        "params",
        "called_params",
        "other_settings",
    )
    .unique()
    .sort("step_number")
)
```

Compare `operation`, `params`, `called_params`, and `other_settings` together
before declaring two steps' recorded settings identical. When a `step_name`
repeats in a resumed run, `inspect_membership`, `inspect_metrics`,
`read_history`, `inspect_csv`, and `inspect_arrays` default to the highest
`step_number` across all current steps (including failed retries, without
falling back to an earlier step); pass `all_steps=True` to include every
matching step position.

### 2. Explain Cache Hits and Misses

```python
from artisan.visualization import explain_reuse

exp = explain_reuse(delta_root, run_id, step_name="score")
# exp.compared_pipeline_run_id, exp.compared_step_run_id
# exp.settings_changed, exp.inputs_changed, exp.software_changed
# exp.cache_reuse, exp.note
```

CLI equivalent: `artisan reuse <run_id> --delta-root <root> --step score --json`.

### 3. Diagnose Failures, Logs, Executions, and Commands

```python
from artisan.visualization import (
    inspect_commands,
    inspect_delivery_diagnostics,
    inspect_executions,
    inspect_failures,
    inspect_step_logs,
    inspect_worker_log,
)

# Columns: step, operation, scope, pipeline_run_id, step_name, execution_run_id,
# timestamp_start, code, field, suggestions, units, error, log
failures = inspect_failures(delta_root, pipeline_run_id=run_id)

# All outer executions (succeeded, failed, cached) with unit_index & resources:
execs = inspect_executions(
    delta_root, pipeline_run_id=run_id, step_name="transform_script"
)

# Full untruncated failure logs (dict[relative_log_path, text], oldest-first):
logs = inspect_step_logs(delta_root, run_id, step_name="transform_script")

# For one execution_run_id (from failures or execs):
# invocations[*].call_path, operation_name,
# recording.commands[*].requested_argv / argv / returncode (omits tool_output)
commands = inspect_commands(delta_root, exec_id)

# Full DeliveryDiagnostics (includes tool_output and in-process callbacks):
diag = inspect_delivery_diagnostics(delta_root, exec_id)
tool_output = diag.invocations[0].tool_output if diag and diag.invocations else None
callbacks = diag.callbacks if diag else ()

# Separate provider log only (returns None for normal local runs):
worker_log = inspect_worker_log(delta_root, exec_id)
```

Rows with `scope="unit"` or `scope="step"` have `execution_run_id=None` and no
log file; report their `units` and `error` directly. From the CLI,
`artisan execution inspect <exec_id> --delta-root <root> [--json]` renders
metadata, per-invocation commands, captured `tool_output` (tail-bounded in
human output, full under `--json`), and callbacks in one command. In Python,
use `inspect_delivery_diagnostics()` when you need captured command
`stdout`/`stderr` (`diag.invocations[i].tool_output`); `inspect_commands()`
omits `tool_output`, and `inspect_worker_log()` returns `None` for normal local
runs.

### 4. Accepted Cohort Filtering and Exact Unrounded Metrics

Always scope to the exact `pipeline_run_id` and target step (especially after
`Filter` or cached steps at shifted step numbers):

```python
import polars as pl
from artisan.visualization import (
    OutcomeSelection,
    inspect_membership,
    inspect_metrics,
    read_metric_observations,
    read_metric_schema,
)

# Accepted step membership (works on live stores AND PublicationExport):
mem = inspect_membership(
    delta_root,
    pipeline_run_id=run_id,
    step_name="score_accepted",
    include_metadata=True,
)

# Exact unrounded flattened metrics:
# columns: name, step, role, artifact_id, origin_step_number, <metric keys>
metrics = inspect_metrics(
    delta_root, pipeline_run_id=run_id, step_name="score_accepted"
)

# Or discover schema & read selected nested metric paths + metadata cleanly:
sel = OutcomeSelection(
    pipeline_run_id=run_id, step_name="score_accepted", role="metrics"
)
# read_metric_schema accepts OutcomeSelection directly, or (delta_root, run_id, step_name=...)
# when discovering available roles:
schema = read_metric_schema(delta_root, sel)
obs = read_metric_observations(
    delta_root,
    sel,
    metric_paths=[["quality", "confidence"], ["geometry", "rmsd"]],
    metadata_keys=["design_id"],
).to_dataframe()

passing = obs.filter(
    (pl.col("quality.confidence") >= 0.8546) & (pl.col("geometry.rmsd") <= 1.2454)
)
pass_rate = passing.height / obs.height
```

`read_metric_observations` requires numeric (`Float64`/`Int64`) values for
`metric_paths` and fails fast with `OutcomeSelectionError` (listing observed
types) when a requested path has zero valid numeric observations and only
non-numeric/non-scalar values (strings, booleans, lists, or objects). Use
`metadata_keys` or `inspect_metrics()` when you need string or structured
fields.

### 5. Paired Run Comparison in Polars

Join run-scoped `read_metric_observations(...).to_dataframe()` frames on their
correspondence metadata key (`meta.<key>`):

```python
import polars as pl
from artisan.visualization import OutcomeSelection, read_metric_observations

base = read_metric_observations(
    delta_root,
    OutcomeSelection(pipeline_run_id=base_run, step_name="score", role="metrics"),
    metric_paths=[["quality", "confidence"], ["geometry", "rmsd"]],
    metadata_keys=["design_id"],
).to_dataframe()
cand = read_metric_observations(
    delta_root,
    OutcomeSelection(pipeline_run_id=cand_run, step_name="score", role="metrics"),
    metric_paths=[["quality", "confidence"], ["geometry", "rmsd"]],
    metadata_keys=["design_id"],
).to_dataframe()

paired = base.join(cand, on="meta.design_id", how="inner", suffix="_cand").with_columns(
    (pl.col("quality.confidence_cand") - pl.col("quality.confidence")).alias(
        "delta_confidence"
    ),
    (pl.col("geometry.rmsd_cand") - pl.col("geometry.rmsd")).alias("delta_rmsd"),
)
unmatched_base = base.join(cand, on="meta.design_id", how="anti")
unmatched_cand = cand.join(base, on="meta.design_id", how="anti")
```

### 6. Trace Lineage and Originating Settings

```python
import polars as pl
from artisan.provenance import AncestorSpec, AnchorSpec, project_lineage
from artisan.storage import ArtifactStore
from artisan.visualization import read_history

proj = project_lineage(
    ArtifactStore(delta_root),
    anchor=AnchorSpec(
        pipeline_run_id=run_id,
        step_name="score_accepted",
        artifact_ids=[target_artifact_id],
        metadata_keys=["design_id"],
    ),
    ancestors={
        "origin": AncestorSpec(
            step_name="generate", include_name=True, include_step=True
        ),
    },
)
produced = (
    read_history(delta_root)
    .filter(pl.col("produced"))
    .select(
        "artifact_id",
        "pipeline_run_id",
        "step_number",
        "step_name",
        "operation",
        "params",
        "called_params",
        "other_settings",
    )
    .unique()
)
with_settings = proj.join(
    produced, left_on="origin::artifact_id", right_on="artifact_id", how="left"
)
```

`project_lineage` emits unprefixed anchor columns (`artifact_id`,
`artifact_type`, `original_name`, `role`, `step_number`, `step_name`,
`origin_step_number`, and `meta::<key>` for `anchor.metadata_keys`) alongside
prefixed hop columns (`<alias>::artifact_id`, `<alias>::original_name` when
`include_name=True`, `<alias>::step_number` / `<alias>::step_name` when
`include_step=True`, `<alias>::meta::<key>`, and flattened metric columns).
Note two provenance subtleties:

- **Passthrough curators** (`Filter`, `Merge`) preserve `artifact_id` and
  `origin_step_number` without creating a new artifact or self-edge, so
  targeting the passthrough's producing step as an `AncestorSpec` from the
  passthrough anchor returns `null`.
- **Pre-admission `file_ref`s** (created when passing raw file paths to
  `IngestCSV` or another `IngestFiles` subclass) have no step output row, so
  targeting a step on `AncestorSpec` returns `null`; omit step selectors
  (`AncestorSpec(artifact_type="file_ref")`) or use
  `store.provenance.get_direct_ancestors` / `get_direct_descendants` (singular;
  `get_direct_descendants_map` for batch mappings) / `artisan provenance`
  (which includes `artifact_type` and `original_name` on the root and each
  edge endpoint). When inspecting
  a `FileRefArtifact`, `fref.path` holds the managed `.bin` carrier path while
  the original filename is `f"{fref.original_name}{fref.extension or ''}"`.

### 7. Inspect Arrays (Without Hydrating Payloads) and Composite Inner Commands

```python
from artisan.visualization import inspect_arrays, inspect_commands, inspect_executions

# Array descriptors (shape, dtype, axis_types, axis_names, layout, units) without payloads:
arrays = inspect_arrays(delta_root, pipeline_run_id=run_id, step_name="embed")

# Composite step outer execution(s) and inner command invocations:
comp_execs = inspect_executions(
    delta_root, pipeline_run_id=run_id, step_name="polish_composite"
)
for exec_id in comp_execs["execution_run_id"].to_list():
    cmds = inspect_commands(delta_root, exec_id)
    for inv in cmds["invocations"]:
        argvs = [c["requested_argv"] for c in inv["recording"]["commands"]]
        print(inv["call_path"], inv["operation_name"], argvs)
```

### 8. Inspect Read-Only `PublicationExport` Bundles

```python
import json

import polars as pl
from artisan.orchestration import list_runs, run_status
from artisan.storage import PublicationExport, is_publication_export
from artisan.visualization import inspect_membership, inspect_metrics

assert is_publication_export(bundle_dir)
runs = list_runs(bundle_dir)
status = run_status(bundle_dir, run_id)
mem = inspect_membership(bundle_dir, pipeline_run_id=run_id, include_metadata=True)
metrics = inspect_metrics(
    bundle_dir, pipeline_run_id=run_id, step_name="score_accepted"
)

# Or read raw metric JSON / trace lineage via PublicationExport.open_store():
store = PublicationExport(bundle_dir).open_store()
metric_ids = mem.filter(pl.col("step_name") == "score_accepted")[
    "artifact_id"
].to_list()
raw_metrics = store.load_metrics_df(metric_ids)  # columns: artifact_id, content
parsed = {
    row["artifact_id"]: json.loads(row["content"].decode("utf-8"))
    for row in raw_metrics.iter_rows(named=True)
}
```

### 9. Step and Execution Timings

```python
from artisan.visualization import PipelineTimings

timings = PipelineTimings.from_delta(delta_root, pipeline_run_id=run_id)
step_df = timings.step_timings()
exec_df = timings.execution_timings()  # all steps, or pass step_number=1
stats_df = timings.execution_stats()  # all steps, or pass step_number=1
```

### 10. Replay One Committed Execution Locally

Replay runs a single committed execution in a fresh diagnostic scratch directory
without altering ordinary cache entries. `--operation` / `operation=` is
optional (defaults to active registries or importing the recorded definition).
Pass `--allow-code-change` / `allow_code_change=True` if the local interpreter
environment differs from when the execution was originally recorded:

```python
from pathlib import Path

from artisan.orchestration import replay_execution

res = replay_execution(
    failed_exec_id,
    delta_root=delta_root,
    working_root=Path("debug/replay"),
    allow_code_change=True,
)
# res.execution_run_id, res.pipeline_run_id
# res.step_result.status, res.step_result.error, res.diagnostic_status
```

CLI equivalent (add `--worker-manifest <pixi.toml> [--worker-env <name>] [--extra-package <dir>]` when replaying against a prepared worker Pixi environment):

```bash
artisan execution replay <exec_id> --delta-root <root> --debug-root <dir> --allow-code-change --json
```
