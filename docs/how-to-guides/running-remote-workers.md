# Run Remote Workers

Use a configured provider runner to place a whole operation or composite worker
on Modal or Slurm. The worker runs preprocess, native Python execution, and
postprocess. Command operations can use separate tool environments declared on
their definitions.

## Prepare software before submitting work

Declare worker software in a locked Pixi project with the same Artisan version
as the controller and the application packages your definitions use. Tool
dependencies remain in the operations' own `Environment` declarations.

For Modal, install `dexterity-artisan[modal]` in the controller and worker
environments and configure your Modal account. Match the full Python version,
required package versions, and operation source on both sides. Replace the
project path and operation in this example with your own.

```python
from pathlib import Path

from artisan.modal import ModalRunner
from artisan.schemas import Environment
from my_application.operations import Align

runner = ModalRunner(
    environment=Environment.from_pixi(Path("worker/pixi.toml").resolve()),
    app_name="alignment-workers",
    environment_name="production",
)
runner.prepare(Align)
```

Create one `ModalRunner` per distinct tool-environment family, with a fixed
`app_name` and an explicit `environment_name` (to isolate branches or
workspaces from Modal's default environment). Preparation builds a layered
Modal image (tool environments cached below worker dependencies and local
wheels) and deploys a fixed-name Modal application (`app_name`) in
`environment_name` (or Modal's active environment when omitted) containing
weightless `AssignmentWorker` and `CallbackWorker` `Cls` definitions tagged
with the image ID. Because runtime placement (`cpus`, `memory_gb`, `gpus`,
`gpu_type`, `time_limit`), read-only `volumes`, and `max_containers` bind at
call time via `Cls.with_options()`, changing operational placement does not
deploy a new Modal app. Without a `time_limit`, a call can run for one hour. `prepare()` still validates the `runner_resources`
passed to it (merged over the operation's defaults), so when preparing an
operation whose portable defaults request GPUs without a Modal `gpu_type`, pass
minimal valid CPU resources (for example
`RunnerResources(cpus=1, memory_gb=2, gpus=0, extra={})`) or a valid canonical
`gpu_type`. Preparation is separate from pipeline execution. Custom
`base_image` overrides must pin an immutable `@sha256:...` registry digest and
provide `git` if any locked worker or tool environment contains `git+` PyPI
dependencies.

For [configuration-selected calls](writing-creator-operations.md#select-calls-through-run-configuration)
on Modal, pass the same `called_operations` mapping to preparation and
submission. Worker-environment callbacks run in-process on the parent
container; omit worker-only callees from `callback_app_names` and
`callback_max_containers` (passing an in-process or unknown key raises
`ValueError`). Isolated foreign-environment callbacks route to a deployed
`CallbackWorker` app in the same `environment_name`, selected through
`callback_app_names` (for foreign-tool callees only) or the derived
`<app_name>-cb-<key>` default (within Modal's 64-character app-name limit). Set
`CalledOperation.runner_resources` to override CPU, memory, GPU, or `gpu_type`
placement on an isolated `CallbackWorker` app (in-process callees share the
parent container and reject `runner_resources` overrides). Distinct foreign tool
environments cannot share an `(environment_name, app_name)` target, and Modal
allows at most one distinct foreign tool environment on the parent and at most
one per isolated callback entry.

Use `callback_max_containers` to cap isolated `CallbackWorker` concurrency per
callee key (for example `max_containers=24, callback_max_containers={"scorer": 24}`).
`ModalRunner.max_containers` caps only the parent `AssignmentWorker` pool and
is not inherited by isolated callbacks; omitted isolated callbacks remain
uncapped (`None`). Modal enforces `max_containers` per distinct `with_options`
profile on an app, while workspace GPU quotas are shared account-wide. If parent
containers occupy 100% of your workspace GPU quota, isolated GPU callbacks
cannot start and will deadlock until parents time out. Keep parent
`max_containers` strictly below your workspace GPU quota and budget parent and
callback pools together.

When preparing several tool-family runners in one script, warm the shared
worker base image serially first, then prepare the remaining families in
parallel with
`ProcessPoolExecutor(mp_context=multiprocessing.get_context("spawn"), max_tasks_per_child=1)`
so each worker starts with isolated Modal SDK state.

For an Apple Silicon Mac controller, prepare the Modal worker image on
Linux x86-64. Give the controller the same locked worker project, local source files
referenced by that lock, prepared Modal image binding in the runner cache,
and access to the deployment. Image lookup verifies the
lock for the Linux worker platform. Keep the controller running until it has
collected the results.

Once prepared, the same compatible image/deployment can serve other operations
and pipelines with covered requirements. Repeated preparation reuses it. Within
a Modal image, operations sharing an environment use one installation; on Slurm,
they share a node-visible prepared prefix or SIF. Different machines or images
may still need their own accessible copy of a target. The current Apptainer
launcher extracts its SIF for each command; see
[Prepare Execute Environments](execute-environments.md#choose-pixi-docker-or-apptainer)
for this runtime cost.

## Select Modal GPUs

Request Modal GPUs at submission time with a positive `gpus` count and an
explicit canonical `gpu_type` in `RunnerResources.extra`. Because
`runner.prepare(...)` deploys weightless `Cls` definitions and binds runtime
resources at call time via `Cls.with_options()`, you do not need to pass the
same operational allocation to `prepare()` and submission; `prepare()` only
validates the `runner_resources` it receives:

```python
from artisan.modal import CANONICAL_MODAL_GPU_TYPES
from artisan.schemas import RunnerResources

resources = RunnerResources(
    cpus=4,
    memory_gb=16,
    gpus=1,
    extra={"gpu_type": "A100-80GB"},
)
```

Inspect `CANONICAL_MODAL_GPU_TYPES` for the qualified set of accepted names
(`A100-40GB`, `A100-80GB`, `A10G`, `B200`, `B300`, `H100`, `H100!`, `H200`,
`L4`, `L40S`, `RTX-PRO-6000`, `T4`).

Artisan validates `gpu_type` locally before importing the Modal SDK, building
images, or deploying functions, and never rewrites it:

- **Aliases are rejected with their canonical replacement.** Modal maps `"A100"`
  to `"A100-40GB"` and `"A10"` to `"A10G"` on its server control plane; specify
  `"A100-40GB"`, `"A100-80GB"`, or `"A10G"` explicitly so deployment identity,
  cache keys, and worker attestation match exactly.
- **Fallback and auto-upgrade specifiers are rejected.** Values such as `"ANY"`,
  `"B200+"`, and fallback lists conflict with Artisan's single-architecture GPU
  contract.
- **`"H100"` vs. `"H100!"`:** Modal may opportunistically upgrade `"H100"`
  containers to H200. Artisan caches GPU steps by their canonical `gpu_type`
  and `gpus` count without launching a live GPU probe during resolution, and
  verifies the observed `nvidia-smi` hardware class and CUDA driver libraries
  inside the worker before unpickling. Requesting `"H100"` accepts both H100
  and opportunistic H200 hosts; specify `"H100!"` when strict H100-only
  placement is required.

Changing operational placement knobs (`cpus`, `memory_gb`, `time_limit`,
`volumes`, `app_name`, `image_id`, `max_containers`, `callback_max_containers`)
does not change the scientific cache key; Artisan records observed placement in
`_artisan/diagnostics/`. Changing `(gpu_count, gpu_type)` when `gpus > 0` or
changing scientific software inputs (base image, builder version, worker or tool
environments, or remote callback definitions) invalidates the cache key.

## Submit through the same pipeline API

Pass each family's configured `ModalRunner` to
`pipeline.run(..., step_runner=runner)`. Do not set `ModalRunner` as
`default_step_runner` in pipelines that include curator steps: `ModalRunner`
implements `AssignmentRunner` (creators and composites) only, not
`CuratorRunner`, so running a curator on `ModalRunner` raises `TypeError`.
Keep `default_step_runner` set to a local `CuratorRunner` — use a prepared
`LocalRunner(environment=...)` rather than bare `LocalRunner()`. Running any
upstream creator or curator on bare `LocalRunner()` disables software caching
for that step, produces fresh producer identity on every run, and cascades
cache misses into every downstream step, including cacheable Modal steps.
Operations and composites use the same `step_runner` submission interface. No
Modal fields belong on the operation and no execute-only HTTP endpoint is
required.

The controller owns pipeline state, staging, and accepted results on the local
filesystem. The Modal runner transfers each unit's frozen inputs and staged
outputs through an ephemeral Modal volume without requiring object storage or
S3 credentials. Provider credentials and read-only mounted datasets are runtime
configuration, not dependencies in the Pixi project. Do not embed credentials
in operation parameters.

For Slurm, configure the matching scheduler runner from `artisan-submitit`.
The runner owns partition selection, allocations, and node launch. The site's
chosen Pixi or Apptainer targets must be prepared and reachable on the nodes.
Validate against the site's actual launcher and filesystem configuration; a
local image build does not prove scheduled execution works.

## Execution contexts and credential boundaries

Every step in an Artisan pipeline runs in one of four execution contexts. Only
the local driver holds storage and cloud credentials or writes to Delta tables.

| Execution context | Code that runs here | Filesystem and mounts visible | Credentials and environment | Permitted side effects |
| --- | --- | --- | --- | --- |
| **1. Authenticated Local Driver** | User script, `PipelineManager`, runner `prepare()`, `ArtifactStore` reads, external exports and uploads | Full local filesystem; local Artisan store (`delta`, `files`, `staging`, `working`); sole Delta writer | Full user shell environment and real `$HOME` (`~/.modal.toml`, `MODAL_TOKEN_*`, cloud/storage credentials) | Pipeline submission, software preparation, post-commit exports and cloud uploads |
| **2. Local Curator Worker** (`LocalCuratorHandle` -> `python -I`) | `execute_curator()` (`Ingest*`, `Filter`, `Merge`, domain curators) | Read-only `CuratorView` of local store (`Merge` gets only artifact IDs); writes only to `staging_root` and unit `scratch` (`HOME=scratch/home`) | Isolated `python -I`; `$HOME` replaced with `scratch/home` (hides `~/.modal.toml`); prepared `LocalRunner(environment=...)` strips ambient env vars | Pure store-snapshot curation staged for controller commit |
| **3. Isolated Local Creator Worker and Tool Subprocess** (`LocalAssignmentHandle` -> `python -I`) | Creator `preprocess()`, `execute_function()`, `postprocess()`; local tool `execute_command()` | Store-blind. Staged unit inputs, read-only `external_files`, and unit `scratch` (`HOME=scratch/home`, `TMPDIR=scratch/tmp`) | Same strict isolation; `PreparedCommandEnvironment` strips all ambient and credential env vars (keeps GPU passthrough and explicit `runtime_env` only) | Pure artifact computation returning `ArtifactResult` |
| **4. Remote Modal Parent / Callback Container and Tool Subprocess** (`AssignmentWorker` / `CallbackWorker`) | Worker layer (`/opt/artisan/worker`): `preprocess()`, `execute_function()`, `postprocess()`, composite orchestration. Tool subprocess (`/opt/artisan/environments/<digest>`): `execute_command()` | Store-blind. Ephemeral transfer volume (framework-managed); read-only `volumes` at logical mount paths (do not call `.resolve()` or `os.path.realpath()`); container `/tmp` scratch | Worker entrypoint preserves container `MODAL_*` tokens strictly for Artisan transport and `CallbackWorker` dispatch; `PreparedCommandEnvironment` strips all `MODAL_*` and ambient env vars from tool subprocesses | Pure artifact computation; callbacks talk to parent only through Artisan Callback IPC |

Follow three operational rules across these boundaries:

- **Do not use `MODAL_*` tokens inside operations.** Container `MODAL_*`
  environment variables exist solely for Artisan's transfer volume and callback
  transport. Calling cloud SDK uploads (such as `modal.Volume.batch_upload()`)
  inside `preprocess()`, `execute_function()`, or `postprocess()` breaks
  local/Modal parity, bypasses Artisan's cache and commit boundary, and leaves
  unrecorded side effects on retries or failed steps.
- **Persist scientific intermediates through step outputs; upload from the
  driver.** Declare scientifically needed intermediates as step or composite
  outputs (or split into separate pipeline steps when independent checkpoints
  are needed). Run external archival, volume uploads, or reporting in the local
  driver after `pipeline.run(...)` commits.
- **Use a prepared local worker for cacheable pipelines.** Pass
  `default_step_runner=LocalRunner(environment=worker_env, cache_root=cache_root)`
  to `PipelineManager.create(...)` when running Modal steps downstream of local
  curators or creators so upstream steps remain cacheable.

## Choose worker packing and checkpoints

A composite unit already executes all its children in one worker. It can invoke
different tool environments without submitting another remote worker for each
child. `batch_strategy.units_per_worker` groups compatible units into an ordered
worker assignment. Each unit retains its own persistence and cache result.

The Modal runner runs one remote function call per unit in order, downloading,
verifying, and publishing each completed unit to the local store before
starting the next unit in the group. Modal reuses warm containers across
sequential units automatically. Polling `FunctionCall.get()` retries transient
Modal and gRPC transport errors (`ConnectionError`, `ServiceError`,
`InternalError`, and `StreamTerminatedError`) idempotently within a
non-resetting 120-second budget (exponential backoff from 1s to 15s, capped by
any close deadline and interrupted immediately on cancellation) without
re-executing the remote unit.

Under `FailurePolicy.CONTINUE`, a closed unit infrastructure failure
(`AssignmentInfrastructureError`, such as input staging, GPU profile mismatch,
or output upload failure) stops new pack dispatches and fails remaining units
in that pack, while allowing already-active sibling packs to finish and commit
their accepted unit results for cache reuse on retry before failing the step.
Remote `CallbackWorker` outputs upload under a per-attempt volume prefix
(`out-<output_attempt_id>`) so preempted and retried callbacks do not collide
on immutable volume writes.

Publishing the step's outputs also requires worker closure. If closure
remains unresolved, the step fails and exposes no outputs. Previously accepted
results retain their acceptance records.

Use separate pipeline steps when an intermediate result needs an independent
checkpoint. Use a composite when children should share an execution boundary
and only selected outputs should be retained.

## Cancellation and verification

Artisan confirms provider cancellation when it has evidence that the owned work
never started or has closed. Cancellation starts with cooperative
`call.cancel(terminate_containers=False)` and also propagates to any active
remote `CallbackWorker` call. Inside a Modal container, cooperative
`InputCancellation` checks command cleanup, releases the container's exclusive
process lease and local scratch only when cleanup is confirmed `CLOSED`, and
re-raises so healthy warm containers remain reusable. If cleanup reaches
`UNKNOWN` or the close deadline expires, the controller escalates to forced
cancellation (`terminate_containers=True`) and marks worker ownership `UNKNOWN`.
See [pipeline and unit cancellation](../concepts/execution-flow.md#cancellation)
for cleanup and result outcomes.

Before using a new provider setup, run a small installed operation and check its
accepted outputs, tool activation, and cleanup. Exercise cancellation as well as
success. GPU availability and host driver integration need their own check.
See [Configure Execution](configuring-execution.md) and
[Prepare Execute Environments](execute-environments.md).

## Inspect live Modal calls and recover interrupted runs

Every dispatched Modal unit writes a bounded diagnostic `DispatchReceipt`
immediately upon `spawn()` to:

```text
<delta_root>/_artisan/diagnostics/dispatch/<step_run_id>/unit-<unit_index>.json
```

The receipt records the remote call handle (`fc-*`), Modal app and environment
names, configured callback apps, local driver PID hint, and settlement status.
Dispatch receipts live strictly under `_artisan/diagnostics/` and are never
copied into `PublicationExport` bundles.

When checking a long-running or disconnected Modal run, inspect all four
independent states before taking action:

```bash
artisan modal status --delta-root runs/delta --run "$RUN_ID" --json
```

`artisan modal status` (and `inspect_modal_run()` in `artisan.modal`) separates:

1. **Local driver process:** whether the recorded `driver_pid` is alive on the
   current host (a same-host hint only, not distributed liveness proof).
2. **Remote parent call (`AssignmentWorker`):** call status (`PENDING`,
   `RUNNING`, `SUCCESS`, `FAILURE`, `TERMINATED`, `TIMEOUT`, or
   `EXPIRED_OR_NOT_FOUND`) alongside the latest mirrored Layer B heartbeat.
3. **Remote callback calls (`CallbackWorker`):** child call counts and any
   active or failed child IDs from Modal's best-effort `get_call_graph()`
   (explicitly noting truncation or retention expiry).
4. **Committed store state:** durable step status, `cancellation_status`,
   `ownership_resolved`, durable unit counts, and whether a terminal plan
   exists.

If a local driver died while remote containers remain active, cancel the
orphaned Modal calls explicitly before abandoning the step:

```bash
artisan modal cancel --delta-root runs/delta --step-run-id "$STEP_RUN_ID" --terminate-containers
artisan store repair --delta-root runs/delta --staging-root runs/staging --apply
artisan store abandon-step \
  --delta-root runs/delta \
  --staging-root runs/staging \
  --step-run-id "$STEP_RUN_ID" \
  --confirm-terminated \
  --reason "Driver host restarted; verified remote Modal calls terminated"
```

`artisan store abandon-step` verifies recorded Modal calls (unless
`--skip-remote-check` is passed), refuses if any remote call is still active or
if unrecovered winners/plans need `artisan store repair --apply`, fences
unresolved assignments, preserves already-committed winning units for automatic
cache reuse, and unblocks `PipelineManager.resume()`. The MCP server
(`artisan-mcp`) stays strictly read-only over local store and diagnostic files
and never makes live Modal network calls.
