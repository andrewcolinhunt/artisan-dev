# Build a Pipeline

Create a pipeline, use operations or composites as steps, and connect their
outputs to the next step. Use `PipelineManager` for tracked, durable, or scaled
runs; for quick scripts, notebooks, or exploratory loops that do not need a
store, see [Call without a pipeline](writing-creator-operations.md#call-operation-directly).

Check your application's existing operations before writing a new one. Use the
[creator authoring guide](writing-creator-operations.md) if none fits your task.

---

## Minimal working example

A complete pipeline that generates data, transforms it, and computes metrics:

```python
from pathlib import Path

from artisan.orchestration import PipelineManager
from artisan.operations.examples import DataGenerator, DataTransformer, MetricCalculator

run_root = Path("runs").resolve()
pipeline = PipelineManager.create(
    name="quickstart",
    delta_root=str(run_root / "delta"),
    staging_root=str(run_root / "staging"),
)
generated = pipeline.run(
    DataGenerator, name="generate", params={"count": 5, "seed": 42}
)
transformed = pipeline.run(
    DataTransformer,
    name="transform",
    inputs={"dataset": generated.output("datasets")},
    params={"scale_factor": 2.0, "noise_amplitude": 0.0},
)
pipeline.run(
    MetricCalculator,
    name="metrics",
    inputs={"dataset": transformed.output("dataset")},
)
summary = pipeline.finalize()
assert summary["overall_success"]
```

The remaining examples assume the imports above and an open pipeline. Use
distinct names when trying several examples in the same run.

---

## Create a pipeline

```python
pipeline = PipelineManager.create(
    name="my_pipeline",
    delta_root=str(run_root / "delta"),
    staging_root=str(run_root / "staging"),
)
```

`delta_root` contains the durable store; `staging_root` holds workers' pending
results. Use absolute local paths so workers can find the same locations from
their execution directories. Use [Configure Execution](configuring-execution.md) for worker
resources, batching, cache policy, and diagnostic directories. Exact arguments
are available through the [Python API entry points](../reference/python-api.md).

Both `delta_root` and `staging_root` are created automatically if they do not
exist. Cluster runner providers can map the default `working_root` to
node-local scratch to avoid shared filesystem contention.

---

## Add steps

Pass an operation or composite class to `pipeline.run()`. Both return a
`StepResult` whose `.output(role)` connects to another step. Source operations
need no inputs; external files enter through ingestion.

### Source (no inputs)

A source step creates artifacts without upstream inputs:

```python
generated = pipeline.run(DataGenerator, name="generate", params={"count": 10})
```

### Sequential (one input)

Wire the output of one step to the input of the next using `output()`:

```python
transformed = pipeline.run(
    DataTransformer,
    name="transform",
    inputs={"dataset": generated.output("datasets")},
    params={"scale_factor": 2.0},
)
```

`generated.output("datasets")` returns an `OutputReference` that already
identifies the source store, exact step attempt, and output role. Artisan resolves
its accepted artifacts when the consumer runs. A later retry does not change the
reference. The dict key (`"dataset"`) must match the consumer's input role name.
If an input role declares a fixed artifact default, omit the role to use that
default. Supplying an empty list for the role explicitly selects no artifacts.

### Ingest (external files)

Bring files from disk into the pipeline as artifacts:

```python
from artisan.operations.curator import IngestCSV

pipeline.run(definition=IngestCSV, name="ingest", inputs=["/data/a.csv", "/data/b.csv"])
```

Artisan copies the source bytes into managed storage and registers a
`FileRefArtifact` before the operation runs. The output role for `IngestCSV` is
`"csv"`.

`IngestCSV` converts and stages each file before moving to the next. One
execution covers the complete import and can be reused as a whole when it
qualifies for caching. Only one file's converted contents need to fit in
worker memory at a time. The commit also needs
[local scratch space](../concepts/storage-and-delta-lake.md#memory-and-local-scratch-space).

The converted outputs become accepted only after the complete execution seals
and its logical commit completes. If conversion fails partway through, none of
that execution's converted CSVs become accepted outputs. Registered raw file
references remain available, and a retry starts conversion from the beginning.

---

## Name your steps

By default, steps are named after the operation. Pass `name=` to give a step a
custom name, then use `output()` to reference it later:

```python
output = pipeline.output

pipeline.run(definition=DataGenerator, name="gen", params={"count": 10})
pipeline.run(
    definition=DataTransformer,
    name="transform",
    inputs={"dataset": output("gen", "datasets")},
)
```

When a name repeats, `output()` selects the current attempt at the highest
matching logical step number. Pass `step_number` to select a particular
position:

```python
output("gen", "datasets", step_number=0)
```

Prefer returned handles when wiring new steps:

```python
generated = pipeline.run(DataGenerator, params={"count": 5})
pipeline.run(DataTransformer, inputs={"dataset": generated.output("datasets")})
```

Name lookup is useful when retrieving a step you did not keep in a variable.
Both forms capture an exact source attempt when the reference is created.

---

## Finalize

`finalize()` waits for all pending futures, shuts down the executor, and returns
a summary dict:

```python
summary = pipeline.finalize()
print(summary["pipeline_name"])
print(summary["total_steps"])
print(summary["overall_success"])
```

Call `finalize()` when you have finished submitting steps, including when every
step used `run()`. It releases the pipeline's executor and runner resources, and
lets [another process write to the store](configuring-execution.md#a-store-that-another-process-is-writing).
`overall_success` is true when the run has at least one step and every current
step succeeded or was skipped. When skipped work matters, check `step_name`,
`status`, and `skip_reason` in each entry of `summary["steps"]`.

---

## Common patterns

### `run()` vs `submit()`

`run()` waits and returns a `StepResult`. `submit()` freezes the call, records a
pending step, and returns a `StepFuture`. Both wire downstream with `.output("role")`.
Use `submit()` to keep the caller available, then call `.done()` to check
completion, `.result()` for the result, `pipeline.artifact_ids(...)` to fetch
accepted artifact IDs without hydrating payloads, or `finalize()` to wait for
all work and clean up. Operations and composites use
these same methods. A curator with output roles discovered during execution
requires `future.result().output(role)` for those roles.

```python
with PipelineManager.create(
    name="async_pipeline",
    delta_root=str(run_root / "delta"),
    staging_root=str(run_root / "staging"),
) as pipeline:
    generated = pipeline.submit(DataGenerator, name="generate", params={"count": 100})
    pipeline.submit(
        DataTransformer,
        name="transform",
        inputs={"dataset": generated.output("datasets")},
    )
# __exit__ waits for pending futures and calls finalize() automatically.
```

### Context-manager form

Use a `with` block when all steps belong to one block of code:

```python
with PipelineManager.create(
    name="batch",
    delta_root=str(run_root / "delta"),
    staging_root=str(run_root / "staging"),
) as pipeline:
    generated = pipeline.run(DataGenerator, name="generate")
    pipeline.run(
        DataTransformer,
        name="transform",
        inputs={"dataset": generated.output("datasets")},
    )
# __exit__ calls finalize() automatically.
```

Leaving the block finalizes the pipeline. For a notebook that adds steps across
cells, keep the manager open and call `finalize()` in the last cell. Until then,
other processes can read the store but not write to it.

### Step-level overrides

Both `run()` and `submit()` accept per-step runner, resource, batching,
cache, and failure-policy overrides. See
[Configuring Execution](configuring-execution.md) for examples and inheritance
rules, and [Python API lookup](../reference/python-api.md) for exact arguments.

### Branching

Feed the same output into separate steps with different parameters:

```python
generated = pipeline.run(DataGenerator, params={"count": 10, "seed": 42})
branch_a = pipeline.submit(
    DataTransformer,
    name="branch_a",
    inputs={"dataset": generated.output("datasets")},
    params={"scale_factor": 2.0, "noise_amplitude": 0.0},
)
branch_b = pipeline.submit(
    DataTransformer,
    name="branch_b",
    inputs={"dataset": generated.output("datasets")},
    params={"scale_factor": 3.0, "noise_amplitude": 0.0},
)
```

### Merging branches

Combine multiple streams into one with `Merge`:

```python
from artisan.operations.curator import Merge

merged = pipeline.run(
    Merge,
    name="merge",
    inputs=[branch_a.output("dataset"), branch_b.output("dataset")],
)
# Downstream uses: merged.output("merged")
```

Pass a list of output references or a mapping from labels to streams. `Merge`
concatenates the inputs into the `"merged"` output role. The output keeps the order
of the streams and of the artifacts in each stream. An artifact that is in two
streams is in the output twice, so a later step processes it twice.

### Filtering by metrics

Score the artifacts before filtering them. This example continues from the
transform step and selects the metric source by its step number.

```python
from artisan.operations.curator import Filter

scored = pipeline.run(
    MetricCalculator,
    name="score",
    inputs={"dataset": transformed.output("dataset")},
)
filtered = pipeline.run(
    Filter,
    name="filter",
    inputs={"passthrough": transformed.output("dataset")},
    params={
        "criteria": [
            {
                "metric": "distribution.median",
                "operator": "gt",
                "value": 0.5,
                "step_number": scored.step_number,
            },
        ],
    },
)
# Downstream uses: filtered.output("passthrough")
```

`"passthrough"` names both the input and output role. `Filter` follows provenance
to match this run's metrics to inputs, and also supports 0-hop self-filtering
when `MetricArtifact`s are passed directly as `passthrough`. Each artifact must
meet every criterion. See the [Filter guide](writing-curator-operations.md#filter)
for metrics from another run, matching rules, and threshold previews.

### Fix misplaced pairs

A step that pairs its inputs by position (`ZIP`, the default) fails with "pairs
are misplaced" when recorded ancestry shows that items of different pairs belong
together. Usually two merges list their streams in a different order, or a `Filter`
removed different items from each input. The error names one item, its partner, and the closer match.

- If one input descends from the other, pass
  `group_by=GroupByStrategy.ANCESTOR_DESCENDANT`. The error suggests this only
  if it gives every item exactly one partner.
- If parallel branches descend from shared ancestors, pass
  `group_by=GroupByStrategy.COMMON_ANCESTOR`. The error suggests this when it
  pairs every item once, or notes how many tuples it would keep when items were
  dropped.
- If related items have the same file name, pass `group_by=GroupByStrategy.NAME`.
- Otherwise, pair the inputs before the step that filters or merges them, rerun
  failed units, or run one operation on the other's output.

If the order is what you want, pass one of the inputs as a list of registered
artifact IDs, which `ZIP` does not check. A negative control that pairs each item
with another item's partner is one example.
[Read the IDs from the store](inspecting-provenance.md#batch-membership-and-multi-hop-traversal),
where the outputs of a step are sorted by artifact ID, and put them in the order you
want.

### Composing operations with composites

Use the same call for a reusable composite. This example uses the installed
`TransformAndScore`; [Write Composite Operations](writing-composite-operations.md)
shows how it is defined. Its children run in one worker per unit, with one
persistence and cache boundary:

```python
from artisan.composites.examples import TransformAndScore

generated = pipeline.run(DataGenerator, params={"count": 10})
combined = pipeline.run(
    TransformAndScore,
    inputs={"dataset": generated.output("datasets")},
)
```

`combined.output("dataset")` and `combined.output("metrics")` connect to later
steps exactly like an operation result. Execution settings apply to the outer
submission. See
[composite submission](writing-composite-operations.md#forward-execution-overrides).

### Select called operations at submission

When a step invokes configured creators or static `CompositeDefinition`s via
`CalledOperation`, pass the same `called_operations` mapping to the runner's
`prepare()` and to `run()` or `submit()`. Set `CalledOperation.runner_resources`
when an isolated local or remote callee needs its own resource allocation
(in-process callees share the parent worker and reject resource overrides). The
calling step retains results through its declared outputs. See
[Select calls through run configuration](writing-creator-operations.md#select-calls-through-run-configuration).

### Optional SLURM execution

Install matching Artisan and `artisan-submitit` packages. Prepare a locked worker
project containing both packages and your application definitions, then pass the
configured runner to the step. This continuation assumes the existing pipeline's
store, staging, files, and working roots are visible at the same absolute paths
on the compute nodes. Replace the shared paths and partition with your site's
settings:

```python
from pathlib import Path

from artisan.schemas import Environment, RunnerResources
from artisan_submitit import SlurmRunner

shared = Path("/shared/artisan/example")
runner = SlurmRunner(
    environment=Environment.from_pixi(
        Path("/shared/software/pixi.toml"), name="worker"
    ),
    cache_root=shared / "prepared",
    log_folder=shared / "scheduler",
    slurm_partition="cpu",
)
resources = RunnerResources(cpus=1, memory_gb=2, time_limit="00:05:00")
runner.prepare(DataTransformer, runner_resources=resources)

pipeline.run(
    definition=DataTransformer,
    name="transform",
    inputs={"dataset": generated.output("datasets")},
    step_runner=runner,
    runner_resources=resources,
)
```

The worker project and prepared cache must also be visible at the same absolute
paths on the nodes. Preparation may install software; submission only verifies
and uses the prepared target.

See [Configuring Execution](configuring-execution.md) for resource and batching recipes.

(reuse-another-run)=
### Use results from another run

A pipeline run groups submissions and manages their execution. The store holds
accepted results that other runs can reuse. Pass a result's `.output(role)` to
another pipeline using that same store; the reference keeps its original source.

If you no longer have the result handle, retrieve it with `get_step`. This
complete example creates two runs in one temporary store:

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from artisan.operations.examples import DataGenerator, MetricCalculator
from artisan.orchestration import PipelineManager, StepStatus
from artisan.visualization import inspect_step

with TemporaryDirectory() as directory:
    root = Path(directory)
    roots = {"delta_root": str(root / "delta"), "staging_root": str(root / "staging")}
    with PipelineManager.create(name="generate", **roots) as first:
        generated = first.run(DataGenerator, params={"count": 2, "seed": 42})
        assert generated.status is StepStatus.SUCCEEDED, generated.error
        source_run_id = first.config.pipeline_run_id

    with PipelineManager.create(name="measure", **roots) as second:
        saved = second.get_step(generated.step_number, pipeline_run_id=source_run_id)
        assert saved.output("datasets") == generated.output("datasets")
        measured = second.run(
            MetricCalculator,
            inputs={"dataset": saved.output("datasets")},
        )
        assert measured.status is StepStatus.SUCCEEDED, measured.error
        outputs = inspect_step(
            roots["delta_root"],
            measured.step_number,
            pipeline_run_id=second.config.pipeline_run_id,
        )
        assert outputs.height == 2
```

The temporary store is deleted when this example ends. Use persistent roots to
keep your results. `get_step` selects the latest attempt at the requested logical
step position when called; the returned handle stays bound to that attempt.
Unlike `pipeline[index]`, its number is a logical step number rather than a list
index. It reads the source result without resuming or changing the earlier run.
A failed latest attempt is returned as failed, without substituting an older success.

Within one manager, a downstream submission waits for a pending source future.
A source owned by another manager must already be terminal with resolved worker
ownership. Wait on that source's `.result()` before submitting the consumer if
needed. A consumer never takes over or cancels the other run's workers.
Different stores require an explicit import via `IngestPipelineStep` rather
than an output reference. Its dynamic output roles are named after each imported
artifact's singular `artifact_type` (for example, `"csv"` or `"metric"`),
accessed via `result.output(artifact_type)`; see
[IngestPipelineStep](writing-curator-operations.md#ingestpipelinestep).

### Resume a previous run

Use `create()` with the same roots to rerun a pipeline script. Already accepted
work may be reused when its inputs and qualified software match. Creation does
not scan orphan staging and adopt unclaimed results.
First confirm that the previous orchestrator has stopped: only one driver or
repair process may write these roots at a time.

Use `resume()` to restore an existing run and append steps:

```python
pipeline = PipelineManager.resume(
    delta_root=str(run_root / "delta"),
    staging_root=str(run_root / "staging"),
)
```

`resume()` is append-only: it restores retained step results and appends new or
retried steps starting after the highest existing step number
(`max(step_number) + 1`), rather than overwriting earlier step positions in
place. When a step name repeats after a retry, `pipeline.output(name, role)`
selects the highest matching `step_number` (pass `step_number=` to pin an
earlier position). Pass `pipeline_run_id="..."` to select a specific run.
Omitting it selects the run with the latest step update. Pass `name="..."` to
override the display name. Supply any custom cache or failure policy again for
new submissions.

When a previous controller stopped after workers sealed results in
`staging_root`, `resume()` (with the default `recover_staging=True`) finishes
previously selected publications and, when this process holds the OS writer
lock and the interrupted step was not cancelled, verifies and adopts valid
sealed results. If every unit of that step settles, `resume()` publishes the
step with its recorded failure policy and closes strictly queued downstream
`pending` steps as `skipped` (`skip_reason="controller_interrupted"`).
Resubmitting those skipped steps after `resume()` assigns new step numbers
starting after the highest existing step number (`max(step_number) + 1`). If
any unit still lacks a seal, `resume()` keeps the seals it already adopted and
raises `PersistenceIntegrityError` naming the unsettled units and
`artisan store abandon-step --confirm-terminated`. Damaged seals, damaged
referenced inputs, or duplicate seals raise `StoreIntegrityError`. On shared
filesystems where OS file locks (`flock`) are only enforced within one host,
confirm that any controller on another host has stopped before resuming. Use a
new run to reuse eligible units from earlier attempts.

`resume(recover_staging=False)` disables both selected-result recovery and seal
adoption. `preserve_staging=True` retains staging after commitment. These
controls are independent of cache policy. See
[Staging preservation and recovery](../concepts/storage-and-delta-lake.md#staging-preservation)
for the retention rules and interrupted-work example.

If the pipeline had a configured default runner, supply a matching instance
when resuming. This applies to configured local workers and external providers.
For a Slurm run, use the explicit environment and shared-path setup above,
with the settings used by that run.

```python
# `runner` is the configured SlurmRunner from the setup above.
pipeline = PipelineManager.resume(
    delta_root=str(run_root / "delta"),
    staging_root=str(run_root / "staging"),
    default_step_runner=runner,
)
```

The default observed local runner can be restored by name.

### List previous runs

Inspect all pipeline runs stored in a delta root:

```python
from artisan.orchestration import list_runs

runs = list_runs(delta_root=str(run_root / "delta"))
print(runs)  # polars DataFrame with run IDs, step counts, and timestamps
```

---

## Common pitfalls

| Problem | Cause | Fix |
|---------|-------|-----|
| `Output role 'X' not available` | Mismatched role name in `.output()` | Check the operation's output role names |
| Downstream step receives 0 artifacts | The selected output is empty | Check the upstream status and inspect its accepted outputs |
| Submission rejects file paths as creator inputs | Passed paths where artifact inputs are required | Use `IngestCSV` first, then wire its output |
| Pipeline hangs on exit | Forgot `finalize()` after using `submit()` | Call `pipeline.finalize()` |
| Re-run a step after changing code or external state | A prior cached result is still eligible | Pass `skip_cache=True`; see [Bypass caching](configuring-execution.md#bypass-caching-and-resume). Use a fresh store only when you want separate history |

---

## Verify

Run your pipeline with a small dataset to confirm wiring and output:

```python
from artisan.orchestration import StepStatus

test_root = Path("test").resolve()
pipeline = PipelineManager.create(
    name="test",
    delta_root=str(test_root / "delta"),
    staging_root=str(test_root / "staging"),
)
step = pipeline.run(definition=DataGenerator, params={"count": 3, "seed": 42})
assert step.status is StepStatus.SUCCEEDED
assert step.succeeded_count == 1  # One source execution creates three artifacts.

from artisan.visualization import inspect_step

outputs = inspect_step(
    str(test_root / "delta"),
    step.step_number,
    pipeline_run_id=pipeline.config.pipeline_run_id,
)
assert outputs.filter(outputs["artifact_type"] == "csv").height == 3
assert pipeline.finalize()["overall_success"]
```

---

## Cross-references

- [Configuring Execution](configuring-execution.md) — resources, batching, step runners
- [Composite wiring methods](writing-composite-operations.md#composite-wiring-methods) — connect child calls and select their public outputs
- [First Pipeline Tutorial](../tutorials/01-getting-started/01-first-pipeline.ipynb) — interactive walkthrough
- [Execution Flow](../concepts/execution-flow.md) — what happens under the hood
- [Writing Creator Operations](writing-creator-operations.md) — building custom operations
