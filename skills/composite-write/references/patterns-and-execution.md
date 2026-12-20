# Composite Patterns, Retention, and Execution

Use this reference alongside `SKILL.md` for complete wiring examples, retention
rules, outer defaults, and direct or pipeline execution patterns.

## Minimal working composite and wiring methods

Put `CompositeDefinition` subclasses in an installed application package so
pipeline workers can import them:

```python
from enum import StrEnum
from typing import ClassVar

from artisan.composites import CompositeContext, CompositeDefinition
from artisan.operations.examples import DataTransformer, MetricCalculator
from artisan.schemas import BatchStrategy, InputSpec, OutputSpec, RunnerResources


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

    runner_resources: RunnerResources = RunnerResources(cpus=2, memory_gb=8)
    batch_strategy: BatchStrategy = BatchStrategy(
        artifacts_per_unit=2,
        units_per_worker=2,
    )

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

| Wiring call | Purpose |
| --- | --- |
| `ctx.input("role")` | Reference to one of the composite's incoming input streams. |
| `ctx.call(ChildOp, name=..., inputs=..., params=...)` | Declare a creator or nested composite call; returns a `CompositeCall` handle. |
| `call.output("role")` | Reference to one output stream of a prior `ctx.call`. |
| `ctx.output("role", ref_or_refs)` | Bind a declared public output role once; pass a list of references to concatenate streams in order while preserving duplicates. |

- Leave `OutputSpec.derives_from` unset on the composite; Artisan projects
  lineage from child operations.
- Omitting a child input role in `ctx.call` uses that child `InputSpec.default`
  if declared; passing `role: []` explicitly supplies zero artifacts.
- `ctx.call` accepts only scientific wiring and `params` — never runner, cache,
  retry, or persistence settings.

## Retention, lineage projection, and nesting

- **Temporary intermediates:** Any child output not bound through `ctx.output`
  remains temporary unless another retained artifact's `required_references`
  policy requires it as support content.
- **Projected lineage:** Artisan preserves ancestry between retained inputs and
  exported outputs across discarded intermediates while keeping direct edges
  between co-exported artifacts distinct from collapsed paths.
- **History metrics:** A metric summarizing an iterative loop remains an ordinary
  `MetricArtifact`; associate it with the final exported artifact without
  persisting discarded intermediates.
- **Nesting:** Passing another `CompositeDefinition` to `ctx.call` expands it
  within the parent boundary. The nested composite's own outer
  `runner_resources`, `batch_strategy`, and `group_by` defaults are ignored,
  while its creator children keep their own scientific behavior and command
  `Environment` declarations.
- **Root partitioning flags:**
  - `independent_input_streams = True`: allows unequal-length root input roles
    as one stream (cannot combine with `group_by` or `artifacts_per_unit`).
  - `shared_input_roles = ("reference",)`: attaches a required singleton input
    role once to every root partition outside pairing.

## Static composites vs. configured creator calls

`compose()` runs statically at compile time: loops and branches may depend on
`self.params`, never on artifact values produced at runtime.

- When intermediate results must decide subsequent calls under one outer step
  boundary, write a creator using `CalledOperation` (`artisan.execution`) and
  `run_operation(..., selection_key=...)` instead (use the `operation-write`
  skill).
- A static `CompositeDefinition` can serve as a `CalledOperation` target when
  all required composite parameters are bound in `CalledOperation.params` so
  `compose()` compiles at capture time (per-request `params` are rejected).
- Nested callbacks (`calls_operations = True` or `called_operations` inside a
  composite callback) are forbidden.

## Preparing software, executing, and verifying

Each command child may declare its own `Environment.from_pixi(...)`. Prepare the
outer composite once through the target runner before submitting; `runner.prepare`
prepares every distinct child tool environment needed for the supplied `params`:

```python
from artisan.execution import Executor
from artisan.operations.examples import DataGenerator
from artisan.orchestration import PipelineManager, StepStatus
from artisan.orchestration.runners import LocalRunner
from artisan.schemas import CSVArtifact

# Direct unpersisted verification without a store:
sample = CSVArtifact.draft(b"id,value\n1,10\n", "sample.csv").finalize()
with Executor() as executor:
    direct = executor.run(TransformAndScore, inputs={"dataset": [sample]})
    assert direct.success
    assert set(direct.artifacts) == {"dataset", "metrics"}
```

For persisted pipeline runs, submit with `pipeline.run(Composite, ...)` or
`pipeline.submit(Composite, ...)`. Sparse submission overrides replace only the
supplied fields of `runner_resources`, `batch_strategy`, or `group_by` (for
example, `runner_resources={"memory_gb": 32}` retains the composite's declared
`cpus`). Children never receive independent step numbers, caches, or recovery
checkpoints; split into separate pipeline steps when an intermediate needs
independent persistence or reuse.
