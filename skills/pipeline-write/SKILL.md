---
name: pipeline-write
description: Write or update an Artisan pipeline script that submits operations or composites, wires exact outputs, and configures runner preparation, resources, caching, and lifecycle. Use operation-write for a missing transformation and pipeline-operate to inspect an existing run.
---

# Write an Artisan Pipeline

Build the requested workflow from existing operations and composites where
possible. Inspect available definitions, input/output roles, parameter
contracts, and compiled composite wiring through the catalog
(`artisan op list [--kind {creator,curator,composite}] --load-module <app>`,
`artisan op describe <name> [--params JSON] --load-module <app>`, or
`artisan.registry.list_operations(load_modules=[...])` /
`artisan.registry.describe(..., load_modules=[...])`, which also lazily expand
already-bootstrapped application catalogs); otherwise use installed definitions
and examples. Do not infer role names from class names.

Use [execution and policies](references/execution-and-policies.md) for wiring
examples, execution policies, batching, caching, and software preparation, and
the [Modal execution reference](references/modal-execution.md) for remote Modal
deployments. Use `artisan op describe` and installed public docstrings for exact
operation signatures.

## Choose durable boundaries

Every submitted step follows one three-bucket retention rule:

1. **Persisted scientific artifacts:** Only outputs declared on the outer
   submitted step — plus support artifacts transitively referenced by those
   outputs via `ArtifactTypeDef.reference_policy()` — commit to the store.
2. **Ephemeral intermediates:** Unexported composite child outputs and callback
   outputs not re-emitted on the outer step stay temporary and are discarded,
   with lineage contracted across them.
3. **Diagnostics only:** Execution timings, `CommandRecording`, bounded
   `tool_output`, GPU/resource observations, failure logs, and replay snapshots
   live under `_artisan/diagnostics/` and are excluded from `PublicationExport`.

Use a composite when creators should share a worker and temporary intermediates;
use separate steps for independently retained and recoverable results. Before
paying for compute, inspect declared outputs and composite wiring
(`composition.exports` and `composition.ephemeral_outputs`) with
`artisan op describe <name> [--params JSON]` (or
`artisan.registry.describe(...)` in Python).
Submit both operations and composites with `pipeline.run` or `pipeline.submit`.
There is no separate composite submission API. Curators such as ingestion,
`Filter`, and `Merge` remain top-level steps.

Before execution, identify the operations, role wiring, software, runner,
store/staging/files roots, and required runtime inputs. Preserve explicit user
choices. Do not turn a local script request into a provider deployment.

## Prepare software explicitly

Use `LocalRunner` from `artisan.orchestration.runners` or an installed provider's
actual runner instance. `LocalRunner()` observes the current Python environment;
it does not claim a locked software identity, so persistent cache reuse is disabled.
Pass a canonical worker `Environment` when qualified prepared software is needed;
for local pure-Python packages whose dependencies are already in the base
`pixi.lock`, layer them with `Environment.from_pixi(..., extra_packages=(pkg_dir,))`
instead of mutating `pixi.lock`.
Operation declarations independently select their command environments.

Call the chosen runner's preparation methods for the definitions and effective
parameters before execution when software must be built or installed. When a
step uses configured creator calls (`CalledOperation`; see the
`operation-write` skill), pass the same `called_operations` mapping to
preparation and submission. See
[execution and policies](references/execution-and-policies.md).
Use provider documentation for its preparation, credentials, storage access, and
resource requirements. Core does not reconstruct arbitrary provider instances.

Keep runtime data and model weights separate from dependency declarations.
Storage, runner, and cloud-provider credentials live exclusively in the
driver/controller environment (for example, host Modal tokens or `StorageConfig`
for local/controller access) — never in durable operation params, output labels,
or canonical software declarations. Scientific workers are store-blind: they
never receive personal shell credentials and never write directly to the
authoritative store. Storage access depends on the provider: Modal keeps the
authoritative store and managed files local on the controller and transfers each
unit's frozen inputs and staged outputs through an ephemeral Modal volume,
whereas Slurm (`artisan-submitit`) requires node-visible access to the same
authoritative store and managed files. Never invent a custom local mirror
fallback.

For Modal pipelines, configure one `ModalRunner` per distinct tool-environment
family with an explicit `environment_name` and fixed `app_name`. Keep
`default_step_runner` local (preferably a prepared `LocalRunner(environment=...)`)
or pass a local runner to curator steps: `ModalRunner` raises `TypeError` if
selected for a curator, because a curator reads the store. See the
[Modal execution reference](references/modal-execution.md) for weightless `Cls`
preparation, canonical GPU selection, remote callbacks, and parallel multi-family
deployment.

## Create, connect, and close

Import `PipelineManager` from `artisan.orchestration`. Create a run with explicit
`name`, `delta_root`, and `staging_root`; supply working/files roots and storage
configuration when needed. Read the active run's ID from
`pipeline.pipeline_run_id` (also returned in `finalize()["pipeline_run_id"]`).
Prefer a context manager, or call `finalize()`
after the last submission. Do not delete scratch while ownership remains unresolved.

Wire named roles with `StepResult.output(role)` or `StepFuture.output(role)`.
`pipeline.output(name, role)` selects the highest matching `step_number` (when a
step name repeats — including after append-only `resume()` retries). Pass
`step_number` to require a specific position. References carry their store and
exact upstream step attempt from creation; they do not follow later retries or
get reinterpreted using the receiving run's step numbers.

Use a completed result from another run directly when it belongs to the same
authoritative store. To retrieve a saved result, use
`pipeline.get_step(step_number, pipeline_run_id=...)`, then its `.output(role)`.
Lookup is read-only and does not resume or recover the source run. Different-store
inputs require an explicit import. A pending source owned by another manager is
not automatically waited on: wait on its future before submitting the consumer.

`run` waits for a `StepResult`. `submit` freezes the request and returns a
`StepFuture`; call `.done()` to check completion, `.result()` to wait for its
result, and `.output(role)` to wire downstream references immediately. To read
committed artifact IDs without hydrating payloads, call
`pipeline.artifact_ids(step_or_ref, role=None, *, step_number=None)` (accepts
`OutputReference`, `StepResult`, `StepFuture`, `step_name`, or `step_number`,
and works after `finalize()`/`close()`). Check terminal status and accepted
outputs rather than assuming a returned future or process exit means success.
For curator roles discovered during execution, use `future.result().output(role)`;
the future itself exposes only the roles declared at submission.

Raw file paths enter through ingestion (use concrete ingesters like `IngestCSV`;
`IngestFiles` is an abstract base class). Pass either a path list
(`inputs=[paths]`) or a role dict (`inputs={"file": [paths]}` using `str` or
`os.PathLike[str]`) to any non-dynamic single-`FILE_REF` curator. Registration
captures full managed bytes before curator admission. Creators consume artifact
inputs or upstream references, not unregistered paths. Cross-store
`IngestPipelineStep` requires local source roots and local storage
(`require_local_storage()` rejects remote store URIs); its dynamic output roles
are named after singular `artifact_type` (e.g., `"csv"`, `"metric"`). Supply
explicit local source roots and do not alter identifiers behind semantic
references. `Filter` also supports 0-hop self-filtering when `MetricArtifact`s
are passed directly as `passthrough`.

Omit an input role to use its declared fixed artifacts, if any. Supply an empty
list to select no artifacts for that role. A step whose inputs are all empty, or
that pairs an empty input with another, is skipped. Its `output(role)` still wires
later steps and selects nothing; independent steps run. `finalize()` counts skips
as success, so check `StepResult.skip_reason` or each entry of
`summary["steps"]` (`"step_name"`, `"status"`, `"skip_reason"`) when an empty
result matters.
Preserve ordered duplicates unless the selected curator deliberately deduplicates.

## Apply execution controls at the boundary

Choose `step_runner`, `runner_resources`, grouping, `batch_strategy`, cache policy,
and failure policy on the outer submission or its documented defaults. In
particular, `artifacts_per_unit` partitions scientific inputs;
`units_per_worker` packs those units in order. Packing does not create child
persistence boundaries or change accepted scientific membership.

Operations and composites can declare their own resource, batch, and grouping
defaults. Supplied resource/batch fields override only those fields; omitted
fields retain the definition defaults. On Modal, `cpus`, `memory_gb`,
`gpus`/`gpu_type`, `time_limit`, read-only `volumes`, and `max_containers` apply
at call time via `Cls.with_options()` without redeploying the app; pass the same
effective resources during preparation only when a runner's prepared profile
depends on them (and pass valid resources to `ModalRunner.prepare()` so upfront
validation succeeds). Nested composites do not reapply their outer defaults or
allocate additional workers.

Do not put runner, cache, retry, or persistence settings on `ctx.call` inside a
composite. Keep authored command environments on the child operations. Native,
Docker, and Apptainer are runner launch choices over the same canonical source.

Use `skip_cache=True` for an intentional recomputation. Observed software and
ineligible operations still execute even when a cache policy permits reuse:

- **Bare `LocalRunner()`:** It does not record its software, so its creators and
  curators run every time. A later step with a prepared runner is still reused when
  they produce the same content in the same order. Use a prepared
  `LocalRunner(environment=...)` to reuse the upstream steps too.
- **Modal operational vs. scientific cache keys:** Changing operational placement
  knobs (`cpus`, `memory_gb`, `time_limit`, `volumes`, `app_name`, `image_id`,
  `max_containers`) preserves `ModalSoftware.software_digest` and reuses cached
  results. Changing `(gpu_count, gpu_type)` or scientific software inputs
  invalidates it.

Under `FailurePolicy.CONTINUE`, a closed unit infrastructure failure
(`AssignmentInfrastructureError`) halts new pack dispatches and fails queued
units, while letting already-active sibling packs drain and commit their
accepted unit results for cache reuse on retry before failing the step
(`StepStatus.FAILED`). A local worker that dies, or a unit that exceeds its
`time_limit`, costs only the unit that was running. Three crashes in a row without a
successful unit between them fail the step.

Cancellation is a request: unresolved worker ownership must remain visible and
must not be interpreted as accepted output or safe scratch removal.

## Resume and verify

Use `create` for a new run, including rerunning a script against existing content;
`create` never adopts orphan staging. Use `resume` with an explicit run ID when
appending to a particular run. `resume` is append-only: retried or resubmitted
steps append at `max(step_number) + 1` rather than overwriting an earlier step
position, and `pipeline.output(name, role)` selects the highest matching
`step_number`. When `recover_staging=True` (the default) and
this process holds the OS writer lock, `resume` finishes previously claimed
commits, verifies and adopts valid sealed results for an interrupted
non-cancelled step, publishes the step if every unit settles, and closes
strictly queued downstream `pending` steps as `skipped`
(`skip_reason="controller_interrupted"`). Pass `recover_staging=False` to
disable recovery and adoption. If any unit lacks a seal or ownership remains
unresolved, `resume` keeps any adopted seals and raises
`PersistenceIntegrityError` naming the unsettled units and
`artisan store abandon-step --confirm-terminated`. Cancelled steps and units
never adopt unclaimed seals. Supply a matching instance again if the original
run used a configured default runner, including a configured local runner. Set
cache and failure policy for new submissions when resuming.

Use one process per store. An open pipeline holds its store until it is closed, so
use a `with` block or call `finalize()`. A second writing process fails with
`StoreInUseError`; do not delete `_artisan/writer.lock` to get past it. To run
scripts side by side, give each its own store, or put their pipelines in one
process.

Pass trusted installed initializer modules through `application_modules` for
application types. They are needed in fresh workers and relevant inspection,
repair, and replay entry points, not only in the driver's imports.

Validate a small representative path before scaling: expected status, output
roles/cardinality, required lineage, asynchronous wiring, and closure. Use public
inspection readers for accepted results. Distinguish local/source tests from
installed or remote provider qualification, and report external dependencies that
were not exercised. For unpersisted direct execution or fast exploratory loops,
use `run_operation` or `Executor.run` instead of fabricating a store or pipeline
receipt.
