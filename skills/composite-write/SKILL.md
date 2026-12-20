---
name: composite-write
description: Write, scaffold, or review an Artisan CompositeDefinition that connects creators under one execution and persistence boundary. Use for reusable operation compositions; use pipeline-write when intermediate steps need independent persistence or recovery.
---

# Write an Artisan Composite

Implement the requested composition with the installed public API. Inspect the
child operations' role, parameter, and lineage contracts before wiring them.
See the [composite writing example](../../docs/how-to-guides/writing-composite-operations.md)
and its [wiring methods](../../docs/how-to-guides/writing-composite-operations.md#composite-wiring-methods).
In an installed application without this source tree,
consult the corresponding published documentation and installed docstrings.

## Choose the boundary

A composite runs creators and nested composites sequentially within each worker
unit. It has one accepted result and cache boundary. Its children do not become
pipeline steps. If an intermediate needs independent persistence, reuse, or
recovery, make it a separate pipeline submission instead.

Store-bound curators such as `Filter`, `Merge`, and ingestion operations stay at
the pipeline level. `compose()` cannot read a store or uncommitted child results.
Creator children must declare static input roles and cannot use NAME or LINEAGE
grouping inside the composite.

## Declare the plan

1. Define `CompositeDefinition`, matching `InputRole`/`OutputRole` enums and
   typed `inputs`/`outputs`. Declare algorithm parameters through a nested
   Pydantic `Params` model and matching `params` field when needed, documenting
   every `Params` field with `Field(description=...)` or a Google-style
   `Attributes:` docstring section (enforced at class definition). Optionally
   declare `tags`, `examples`, and `internal = True` (for private building-block
   helpers that should stay out of default `list_operations()` output).
2. Implement `compose(self, ctx: CompositeContext) -> None` with `ctx.input`,
   `ctx.call`, and `ctx.output`. Import these types from `artisan.composites`.
3. Pass scientific inputs and effective parameters to each `ctx.call`. Omitting
   an input role uses the child `InputSpec`'s declared default artifact(s) if
   any (`snapshot_default()`), whereas passing `role: []` explicitly binds zero
   artifacts. Use a unique `name` when it makes repeated calls easier to
   identify.
4. Bind every declared public output exactly once. An ordered list of references
   concatenates streams and preserves duplicate occurrences. Only optional
   outputs may be explicitly empty.

For root input partitioning, set `independent_input_streams = True` when
unequal-length root input roles should run as one stream (cannot be combined
with `group_by`), and `shared_input_roles = (...)` for required singleton input
roles attached once to every root partition.

References contain wiring, not artifact values or futures. Loops and conditions
may depend on parameters, but not on future output contents. For a
data-dependent or adaptive loop under one outer boundary, write a creator with
`CalledOperation` and configured `run_operation` calls instead (see
`operation-write` and
[configured creator calls](../../docs/how-to-guides/writing-creator-operations.md#select-calls-through-run-configuration)).
Keep composition deterministic and free of provisioning, command execution, and
filesystem I/O. Do not attach child runner, cache, retry, batching, or
persistence settings. Base scientific wiring on `Params`, not on
execution-default fields.

## Select what survives

Artisan applies one three-bucket retention boundary:

1. **Persisted scientific artifacts:** Only outputs declared on the outer
   submitted step — plus support artifacts transitively referenced by those
   outputs via `ArtifactTypeDef.reference_policy()` — commit to the store.
2. **Ephemeral intermediates:** Unexported composite child outputs and callback
   outputs not re-emitted on the outer step stay temporary and are discarded,
   with lineage contracted across them.
3. **Diagnostics only:** Timings, `CommandRecording`, bounded `tool_output`,
   GPU/resource observations, failure logs, and replay snapshots live under
   `_artisan/diagnostics/` and are excluded from `PublicationExport`.

Choose the intended public outputs explicitly. Child operations retain their
ordinary lineage declarations; leave composite `OutputSpec.derives_from` unset
instead of repeating those declarations. Check the static retention boundary
before execution with `artisan.registry.describe_retention(Definition, params=...)`
or `artisan op describe <name> --retention [--params JSON]`.

Export both a structure and its metric when their direct relationship should
survive. A history metric can remain an ordinary metric associated with the
final structure; it does not require persisting every intermediate. Preserve
exact occurrence identity when the same artifact appears more than once.

See [Composites and Composition](../../docs/concepts/composites-and-composition.md)
for projection and retention rules. Do not invent identifier rewriting or infer
lineage from filenames.

## Execute and verify

Submit through the same `pipeline.run(Definition, ...)` or
`pipeline.submit(Definition, ...)` used for operations. Pipeline workers require
composites defined in installed, importable modules; classes defined in
`__main__` or notebook cells work only for standalone `run_operation` or
`Executor.run`. Runner placement, resources, grouping, batching, cache, and
failure policies belong to that outer submission. Each command child may declare
its own canonical tool `Environment`; preparation remains explicit through the
selected runner.

A static `CompositeDefinition` can also serve as a `CalledOperation` target
inside a creator's configured `run_operation` calls: bind all required composite
parameters in `CalledOperation.params` so `compose()` compiles statically at
capture time. Nested callbacks (`calls_operations = True` inside a composite
callback) are forbidden.

Declare `runner_resources`, `batch_strategy`, and `group_by` defaults on a
composite when it needs reusable outer settings. Submission overrides patch only
the supplied fields; omitted fields retain the declaration. The composite author
chooses its worker allocation without combining child resource defaults. These
outer defaults do not apply when the composite is nested through `ctx.call`:
nested composites expand within their parent's boundary.

Wire the returned result or future through `.output(role)`, just as for an
operation. The reference identifies its exact source attempt and store. A saved
result selected with `pipeline.get_step(step_number, pipeline_run_id=...)` uses
the same interface; cross-run inputs require the same authoritative store.

For direct calls or local authoring checks without a store, call
`run_operation(Definition, inputs=..., params=...)` or use `Executor` from
`artisan.execution` as a context manager with
`executor.run(Definition, inputs=..., params=...)`. Inputs are finalized
artifacts with local carriers. `Executor` retains temporary artifacts across
sequential calls, and neither entry point writes to a store or provisions
software. See
[Prepare Execute Environments](../../docs/how-to-guides/execute-environments.md)
when a child needs prepared software.

Verify the requested behavior with a small real invocation: selected output roles,
ordered duplicates, optional empties, and relevant lineage/reference relationships.
For a persisted pipeline test, check one outer step and its accepted output
membership. Do not test independent child cache entries or fabricate committed
artifacts to make the example pass.
