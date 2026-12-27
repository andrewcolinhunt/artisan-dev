# Write Composite Operations

A composite connects creators and selects the outputs to keep. Call a static
composite directly in Python with `run_operation` or `Executor` (see
[Call without a pipeline](writing-creator-operations.md#call-operation-directly)),
or submit it through `pipeline.run()` or `pipeline.submit()` for tracked
persistence and scaling. In a pipeline, each execution unit runs its children
in one worker and persists one boundary result.

## Minimal working example

Add this definition to an installed application package, for example in
`example_ops/compositions.py`. It transforms a dataset and returns both the
transformed data and its metrics. Pipeline workers need installed, importable
definitions; a class defined only in a script or notebook is not sufficient.

```python
from enum import StrEnum
from typing import ClassVar

from artisan.composites import CompositeContext, CompositeDefinition
from artisan.operations.examples import DataTransformer, MetricCalculator
from artisan.schemas import InputSpec, OutputSpec


class TransformAndScore(CompositeDefinition):
    name = "transform_and_score"

    class InputRole(StrEnum):
        DATASET = "dataset"

    class OutputRole(StrEnum):
        DATASET = "dataset"
        METRICS = "metrics"

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.DATASET: InputSpec(artifact_type="csv"),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.DATASET: OutputSpec(artifact_type="csv"),
        OutputRole.METRICS: OutputSpec(artifact_type="metric"),
    }

    def compose(self, ctx: CompositeContext) -> None:
        transformed = ctx.call(
            DataTransformer,
            name="transform",
            inputs={"dataset": ctx.input("dataset")},
            params={"scale_factor": 2.0, "variants": 1, "seed": 100},
        )
        scored = ctx.call(
            MetricCalculator,
            name="score",
            inputs={"dataset": transformed.output("dataset")},
        )
        ctx.output("dataset", transformed.output("dataset"))
        ctx.output("metrics", scored.output("metrics"))
```

(composite-wiring-methods)=
### Wiring methods

Artisan supplies `ctx` when it compiles the composite. The four methods in
`compose()` describe how data will flow when a worker runs the plan.

| Call in the example | What it declares |
| --- | --- |
| `ctx.input("dataset")` | A reference to the composite's incoming dataset. |
| `ctx.call(DataTransformer, ...)` | A creator or nested composite call. The returned handle, `transformed`, gives access to its output roles. |
| `transformed.output("dataset")` | A reference to the transform's dataset output. The example feeds it to the scorer and also exports it. |
| `ctx.output("metrics", scored.output("metrics"))` | Binds the composite's public metrics role to the scorer's output. Pass a sequence of references to concatenate streams in order. |

Leave `derives_from` unset on the composite's `OutputSpec`s because Artisan
projects lineage from the children.

## Run the composite in a pipeline

For quick local runs without a store, call a static composite directly with
`run_operation` or `Executor` (see
[Call without a pipeline](writing-creator-operations.md#call-operation-directly)).
For tracked persistence and scaling, install the package in your worker
environment and submit it through `pipeline.run()` or `pipeline.submit()`:

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from example_ops.compositions import TransformAndScore

from artisan.operations.examples import DataGenerator
from artisan.orchestration import PipelineManager, StepStatus
from artisan.visualization import inspect_step

with TemporaryDirectory() as directory:
    root = Path(directory)
    with PipelineManager.create(
        name="composition_example",
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
    ) as pipeline:
        generated = pipeline.run(DataGenerator, params={"count": 2, "seed": 42})
        scored = pipeline.run(
            TransformAndScore,
            inputs={"dataset": generated.output("datasets")},
        )
        assert scored.status is StepStatus.SUCCEEDED, scored.error
        outputs = inspect_step(
            str(root / "delta"),
            scored.step_number,
            pipeline_run_id=pipeline.config.pipeline_run_id,
        )
        assert outputs.height == 4  # Two datasets and their two metrics.
        assert len(pipeline) == 2  # Generate, then the whole composite.
```

The temporary directory is deleted when the example ends. Use a persistent path
for results you want to keep. For asynchronous submission, use
`pipeline.submit(TransformAndScore, ...)`; its `StepFuture.output(role)` wires a
dependent step and `.result()` returns the completed step result.

## Choose what persists

Artisan follows one three-bucket retention rule for every submitted step:

1. **Persisted scientific artifacts:** Only outputs declared on the outer
   submitted step — plus support artifacts transitively referenced by those
   outputs via `ArtifactTypeDef.reference_policy()` — commit to the store.
2. **Ephemeral intermediates:** Internal composite child outputs not bound to
   `ctx.output(...)` and callback outputs not re-emitted on the outer step stay
   in worker memory/scratch and are discarded; Artisan contracts lineage across
   discarded intermediates.
3. **Diagnostics only:** Execution timings, `CommandRecording`, bounded
   `tool_output`, GPU/resource observations, failure logs, and replay snapshots
   live under `_artisan/diagnostics/` and are excluded from `PublicationExport`.

This example exports both the transformed dataset and its metric, preserving
their direct relationship. To keep only metrics, remove the dataset output role,
its `OutputSpec`, and its `ctx.output` call. Intermediate datasets then disappear
unless a retained artifact type explicitly requires one as a semantic reference.

For a fixed sequence of refinement iterations, use a parameter-dependent Python
loop to declare repeated calls, then export only the final result. An operation
can produce a metric containing a whole history; it remains an ordinary metric.
Its lineage should name the final structure if that is the relationship the
operation intends to retain. Discarded structures do not acquire stored rows
merely because they contributed to that metric's values.

`ctx.output(role, [first, second])` concatenates compatible output streams in
order. Repeating a reference preserves repeated occurrences. Every declared
output role must be bound once. An optional output can be explicitly empty.

### Inspect composite wiring and retention before running

Composites register alongside operations in `artisan.registry`, `artisan op`,
and `artisan-mcp` with `kind="composite"`. Document every `Params` field using
`Field(description=...)` or a Google-style `Attributes:` docstring section (just
like `OperationDefinition`), and set `internal = True` on private helper
operations so catalog listings remain deterministic.

Preview persisted outputs, support-reference policies, and ephemeral child
outputs statically (without workers or a store) before submitting a step:

```bash
artisan op list --kind composite --load-module artisan.composites.examples
artisan op describe generate_and_score --retention --load-module artisan.composites.examples
artisan op describe generate_and_score --retention --params '{"count": 3}' --json --load-module artisan.composites.examples
```

From Python, call `artisan.registry.describe_retention(Definition, params=...)`
for the typed `RetentionSummary` (and `.format_text()` for terminal output).
When a composite has required `Params` without defaults, `artisan op describe`
reports `composition.status == "requires_params"` with `required_params`; pass
`--params JSON` (or `params=...` to `describe_retention` / `describe`) to
compile its exact parameter-dependent call graph.

## Add parameters

Use a nested Pydantic `Params` model and a `params` field, as with an operation.
The composite validates parameters before building its plan. Forward values to
children explicitly through `ctx.call(..., params=...)`.

Loops and conditionals may depend on those parameters. They cannot depend on
future artifact values: `CompositeRef` describes wiring and contains no result
data. For data-dependent or adaptive loops under one outer step boundary, use
`CalledOperation` as shown in
[Select calls through run configuration](writing-creator-operations.md#select-calls-through-run-configuration).
Keep scientific choices in `Params`; do not choose calls based on worker
resources or batch defaults. Do not read stores, dispatch workers, or install
software inside `compose`.

## Use fixed artifact defaults

Operations and composites can declare [fixed artifact defaults](writing-creator-operations.md#fixed-artifact-defaults)
on their inputs. When `ctx.call` omits a role, that child uses its own declaration.
Explicit wiring takes precedence, including wiring that later produces no values.
To supply an explicitly empty role, use `inputs={"role": []}` in `ctx.call`.
The child's ordinary input validation still applies.

Artisan captures those dependencies with the outer submission before returning
its future. They do not add steps or change the outer batch sizes. Two children
with an input named `weights` can use different defaults. To give both the same
parent input, explicitly wire `ctx.input("weights")` into both calls. A matching
name alone does not connect them.

(declare-step-defaults)=
## Declare step defaults

A composite can declare `runner_resources`, `batch_strategy`, and `group_by`
defaults just like an operation. For example, add this subclass to your installed
application package to reuse the built-in composition with different defaults:

```python
from artisan.composites.examples import TransformAndScore
from artisan.schemas import BatchStrategy, RunnerResources


class BatchedTransformAndScore(TransformAndScore):
    name = "batched_transform_and_score"
    runner_resources: RunnerResources = RunnerResources(cpus=4, memory_gb=16)
    batch_strategy: BatchStrategy = BatchStrategy(
        artifacts_per_unit=2,
        units_per_worker=3,
    )
```

The author chooses one worker allocation for the composite. Artisan does not
combine its children's resource requests. These defaults apply when this
composite is the submitted boundary. If another composite calls it with
`ctx.call`, its outer resource, batching, and grouping defaults are not reapplied;
the nested composition expands within the parent's boundary.

For root input partitioning on a `CompositeDefinition`:

- Set `independent_input_streams = True` when unequal-length root input roles
  should run together as one stream. This cannot be combined with `group_by` or
  scientific batching overrides (`artifacts_per_unit`, `max_artifacts_per_unit`).
- Set `shared_input_roles = ("reference",)` for required singleton input roles
  that attach once to every root partition and are excluded from pairing.
  Callers supply one occurrence (or a single-artifact fixed default), just as
  for [shared creator inputs](writing-creator-operations.md#share-one-selected-input-across-batches).

## Forward execution overrides

Choose placement, resources, batching, caching, and failure policy on the outer
`pipeline.run` or `submit` call. For example, continuing with an existing
`pipeline`, `generated` result, and configured `runner`:

```python
scored = pipeline.run(
    TransformAndScore,
    inputs={"dataset": generated.output("datasets")},
    step_runner=runner,
    batch_strategy={"artifacts_per_unit": 2, "units_per_worker": 2},
)
```

Overrides replace only the fields you supply. For example,
`runner_resources={"memory_gb": 32}` on `BatchedTransformAndScore` keeps its four
CPUs, while `batch_strategy={"units_per_worker": 2}` keeps its two-artifact units.
Omitting `group_by`, or passing `None`, keeps the declared grouping default.

These settings govern the submitted boundary. `ctx.call` accepts scientific
wiring and parameters; it has no child runner, persistence, cache, or retry
settings. Separate pipeline submissions when an intermediate needs an independent
checkpoint. Tool environments remain declarations on the child operations;
different command environments do not require different workers.

(author-composite-nesting)=
## Nesting composites

Pass another `CompositeDefinition` to `ctx.call` to expand it inside the same
boundary. A nested composite does not create a separate persisted step or cache.
Its outer execution defaults are ignored, while creator children keep their own
scientific invocation behavior.

Creator children must declare static input roles. Their grouping may be ZIP or
CROSS_PRODUCT; NAME and LINEAGE grouping require pipeline-level selection and
cannot run inside a composite. Curators such as `Filter` and `Merge` stay top-level
pipeline steps; they work on committed artifacts, not on uncommitted children inside
a scientific composite.

A static `CompositeDefinition` can also serve as a `CalledOperation` target for
a creator's configured `run_operation` calls: bind all required composite
parameters in `CalledOperation.params` so `compose()` compiles statically at
capture time (per-request `params` are rejected). Nested callbacks
(`calls_operations = True` or `called_operations` inside a composite callback)
are forbidden. See
[Select calls through run configuration](writing-creator-operations.md#select-calls-through-run-configuration).

See [Composites and Composition](../concepts/composites-and-composition.md) for
the boundaries and [Prepare Execute Environments](execute-environments.md) for
worker and tool software.
