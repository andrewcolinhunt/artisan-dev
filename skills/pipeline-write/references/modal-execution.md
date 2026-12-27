# Modal Execution Reference

Use `ModalRunner` from `artisan.modal` to place creator and composite workers on
Modal while keeping the authoritative store local on the controller.

## Storage model and per-family app topology

The controller owns pipeline state, Delta tables, staging, and managed files on
the local filesystem. `ModalRunner` transfers each unit's frozen inputs and
staged outputs over an ephemeral Modal volume; no S3-backed store is required.
Keep the controller process running until it collects results.

Configure one `ModalRunner` per distinct tool-environment family:

- **`app_name`:** 1–64 portable characters (`[A-Za-z0-9._-]`, starting with an
  alphanumeric character) and must not resemble a Modal app ID (`ap-` followed
  by 22 alphanumeric characters). Use fixed, stable family names so repeated runs
  reuse deployments.
- **`environment_name`:** 2–64 portable characters starting with an alphanumeric
  character (or `None` to use Modal's active environment). Set it explicitly to
  isolate development or branch deployments from shared environments.
- **`AssignmentRunner` only:** `ModalRunner` does not implement `CuratorRunner`
  and raises `TypeError` if selected for a curator. Keep `default_step_runner`
  local (use a prepared `LocalRunner(environment=...)` so upstream steps remain
  cacheable) and pass each family's `ModalRunner` via `step_runner=...`.
- **Read-only volumes and external files:** Attach read-only datasets or model
  weights through `volumes` (`ModalVolumeBinding`) and `external_files`. Never
  call `Path.resolve()` or `os.path.realpath()` on mounted external roots
  because the provider internal volume path differs from the logical mount path.

## Weightless `Cls` preparation and call-time options

`runner.prepare(...)` builds layered `copy=True` images (tool environments
cached below worker dependencies and local packages) into the local prepared
Modal image cache, verifies controller compatibility, and deploys fixed-name
`AssignmentWorker` and `CallbackWorker` classes tagged with `artisan_image_id`.
Deployment does not bake `gpu`, `volumes`, `max_containers`, or
`callback_max_containers` into the app. For pure-Python experiment packages
that reuse the base worker environment's locked dependencies, pass
`Environment.from_pixi(base_manifest, name="default", extra_packages=(pkg_dir,))`;
overlay wheels install in the top `worker-code` layer while reusing cached
`tool_dirs` and `worker-deps` layers.

`prepare()` still validates `runner_resources` before building or deploying.
When preparing GPU operations whose defaults omit `gpu_type`, pass either
minimal valid CPU resources or explicit canonical GPU resources. At execution
time, `cpus`, `memory_gb`, `gpus`/`gpu_type`, `time_limit`, read-only `volumes`,
and `max_containers` bind per call via `Cls.with_options()`, so changing runtime
placement does not deploy a new app. `time_limit` defaults to one hour on Modal. Custom `base_image` overrides must use an
immutable `@sha256:...` registry digest and include `git` whenever any locked
worker or tool environment contains `git+` PyPI dependencies.

```python
from pathlib import Path

from artisan.modal import ModalRunner
from artisan.orchestration import PipelineManager
from artisan.orchestration.runners import LocalRunner
from artisan.schemas import Environment, RunnerResources
from my_application.operations import Align, IngestInputs

worker_env = Environment.from_pixi(Path("worker/pixi.toml").resolve())
local_runner = LocalRunner(environment=worker_env)
align_runner = ModalRunner(
    environment=worker_env,
    app_name="my-app-align",
    environment_name="dev",
    max_containers=8,
)

# Weightless preparation: passes resource validation without baking GPU/volumes.
align_runner.prepare(
    Align,
    runner_resources=RunnerResources(cpus=1, memory_gb=2, gpus=0, extra={}),
    application_modules=("my_application",),
)

run_root = Path("runs").resolve()
with PipelineManager.create(
    name="align-run",
    delta_root=str(run_root / "delta"),
    staging_root=str(run_root / "staging"),
    default_step_runner=local_runner,
    application_modules=("my_application",),
) as pipeline:
    ingested = pipeline.run(IngestInputs, inputs=["inputs/sample.dat"])
    aligned = pipeline.run(
        Align,
        inputs={"data": ingested.output("data")},
        step_runner=align_runner,
        runner_resources=RunnerResources(
            cpus=4,
            memory_gb=16,
            gpus=1,
            extra={"gpu_type": "A100-80GB"},
        ),
    )
```

## Canonical GPU SKUs and zero-probe resolution

Requesting `gpus > 0` requires an explicit canonical `extra={"gpu_type": ...}`
from `CANONICAL_MODAL_GPU_TYPES` (`artisan.modal`):

- `A100-40GB`, `A100-80GB`, `A10G`, `B200`, `B300`, `H100`, `H100!`, `H200`,
  `L4`, `L40S`, `RTX-PRO-6000`, `T4`.

Validation runs locally before importing the Modal SDK or building images:

- Setting `gpu_type` when `gpus=0`, passing unknown `extra` keys, or appending
  `:count` suffixes fails immediately with `ValueError`.
- Aliases (`"A100"`, `"A10"`) and fallback/auto-upgrade specifiers (`"ANY"`,
  `"B200+"`) are rejected. Specify the exact canonical SKU.
- **`"H100"` vs. `"H100!"`:** Modal may opportunistically upgrade `"H100"`
  containers to H200. Request `"H100"` when H100 or opportunistic H200 hardware
  is acceptable; request `"H100!"` for strict H100-only placement.

`ModalRunner.resolve()` launches zero containers. It checks the local prepared
image binding, hydrates `Cls.from_name(...)` for both `AssignmentWorker` and
`CallbackWorker`, and checks `App.lookup(...).get_tags()` against the expected
`artisan_image_id`. Inside the live container, the worker runs
`verify_modal_function()` and `capture_worker_gpu()` (checking `nvidia-smi`
hardware class, device count, and CUDA loader) before unpickling the assignment.

## Remote callbacks (`called_operations`, `callback_app_names`, `callback_max_containers`)

When a parent creator invokes configured callees via `run_operation`, pass the
exact same `called_operations` mapping to `runner.prepare(...)` and pipeline
submission:

- **Routing:** Callees using only the worker environment run in-process on the
  parent container. Isolated callees using a foreign tool environment route to
  deployed `CallbackWorker` apps in the same `environment_name`.
- **`callback_app_names`:** Map only isolated callee keys to explicit app names.
  Passing a key that targets an in-process callee or an unknown key raises
  `ValueError`.
- **`callback_max_containers`:** Map isolated callee keys to a positive integer
  or `None` to cap each `CallbackWorker` pool independently (rejects in-process
  keys, unknown keys, `bool`, and values `< 1`). `ModalRunner.max_containers`
  caps only the parent `AssignmentWorker` pool and is **not** inherited by
  isolated callbacks; omitted callbacks remain `None`.
- **Workspace GPU quota deadlock warning:** Modal enforces `max_containers` per
  distinct `with_options` profile on an app, while workspace GPU quotas are
  shared account-wide. If parent containers fill 100% of the workspace GPU
  quota, isolated GPU callbacks cannot start and deadlock until parents time
  out. Always keep parent `max_containers < workspace GPU quota` and budget
  `max_containers` and `callback_max_containers` together.
- **Fallback names and collisions:** Isolated callees omitted from
  `callback_app_names` derive `<app_name>-cb-<key>` (sanitized) and fail if the
  derived name exceeds Modal's 64-character limit. Distinct images cannot share
  the same `(environment_name, app_name)` target; assign distinct names in
  `callback_app_names`.
- **Per-callee resources:** Set `CalledOperation.runner_resources` to override
  CPU, memory, GPU, or `gpu_type` placement on an isolated `CallbackWorker` app
  (in-process callees run on the parent container and reject `runner_resources`
  overrides).
- **Environment limits:** A Modal step with `called_operations` allows at most
  one distinct foreign tool environment on the parent and at most one distinct
  foreign tool environment per isolated callback entry. Nested callbacks
  (`calls_operations = True` inside a callee or composite callback) are
  forbidden.
- **Driver-only credentials:** Container `MODAL_*` variables are an internal
  Artisan transport detail (and stripped from tool subprocesses). Operations
  must remain pure and must never upload to Modal volumes or external services
  inside `preprocess()`, `execute_function()`, or `postprocess()`; perform
  external uploads from the local driver after `pipeline.run(...)` commits.

## Parallel multi-family preparation

When preparing multiple tool-family apps, warm the shared worker and command
witness base image serially first (for example, prepare the worker-only family
before tool families), then fan out the remaining families in separate `spawn`
subprocesses with `max_tasks_per_child=1`. Fresh `spawn` workers isolate Modal's
process-global SDK state and `MODAL_IMAGE_BUILDER_VERSION`.

```python
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from artisan.modal import ModalRunner
from artisan.schemas import Environment, RunnerResources


def _prepare_family(
    worker_manifest: str,
    app_name: str,
    environment_name: str,
    definition_cls: type,
) -> None:
    runner = ModalRunner(
        environment=Environment.from_pixi(Path(worker_manifest)),
        app_name=app_name,
        environment_name=environment_name,
    )
    runner.prepare(
        definition_cls,
        runner_resources=RunnerResources(cpus=1, memory_gb=2, gpus=0, extra={}),
    )


def prepare_families(
    worker_manifest: Path,
    environment_name: str,
    base_family: tuple[str, type],
    tool_families: list[tuple[str, type]],
    *,
    max_workers: int = 4,
) -> None:
    manifest = str(worker_manifest.resolve())
    # Warm the shared worker/witness layers serially before parallel tool builds.
    _prepare_family(manifest, base_family[0], environment_name, base_family[1])
    ctx = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(
        max_workers=max_workers,
        mp_context=ctx,
        max_tasks_per_child=1,
    ) as pool:
        futures = [
            pool.submit(_prepare_family, manifest, app, environment_name, defn)
            for app, defn in tool_families
        ]
        for future in futures:
            future.result()
```

## Resilience and cancellation

- **Bounded transient poll retries:** `FunctionCall.get()` retries transient
  Modal and gRPC transport errors (`ConnectionError`, `ServiceError`,
  `InternalError`, `StreamTerminatedError`) idempotently within a non-resetting
  120s budget (1s to 15s exponential backoff), bounded by any active close
  deadline and interrupted immediately on cancellation.
- **Warm-container cancellation and escalation:** Cooperative
  `call.cancel(terminate_containers=False)` triggers Modal `InputCancellation`.
  Workers release their exclusive process lease and local scratch only when
  cleanup is confirmed `CLOSED`, keeping healthy warm containers reusable.
  `UNKNOWN` ownership or an expired close deadline escalates to forced
  cancellation (`terminate_containers=True`).
- **Sibling draining under `FailurePolicy.CONTINUE`:** On a closed
  `AssignmentInfrastructureError` (input staging, GPU profile mismatch, or
  output upload failure), the controller stops dispatching new packs and fails
  remaining units in the failed pack while letting active sibling packs drain
  and commit accepted unit results for cache reuse on retry before failing the
  step.
- **Preemption-safe remote callbacks:** Remote `CallbackWorker` output blobs
  upload under a fresh per-attempt prefix (`out-<output_attempt_id>`) so
  preempted retries do not collide on immutable volume writes, and parent
  cancellation cancels the active remote callback call.

## Cache invariance, diagnostics, and replay

- **Included in `ModalSoftware.software_digest`:** `base_image`,
  `builder_version`, measured worker `runtime`, sliced scientific software
  digests (worker, tool environments, compatibility, and remote callees), and
  `(gpu_count, gpu_type)` whenever `gpu_count > 0` (for parent and remote
  callees).
- **Excluded from `ModalSoftware.software_digest`:** operational placement knobs
  — `cpus` (`milli_cpu`), `memory_gb` (`memory_mb`), `time_limit`
  (`timeout_seconds`), `volumes`, `app_name`, `image_id`, `max_containers`, and
  `callback_max_containers`.
  Changing these reuses cached results while recording the actual placement of
  newly executed units in `ExecutionResourcesObservation` under
  `_artisan/diagnostics/` (omitted from `PublicationExport`).
- **Prevent upstream cache cascades:** Do not run upstream local creators or
  curators on bare `LocalRunner()`; uncacheable upstream steps generate fresh
  producer attribution on every run and cause cache misses on all downstream
  Modal steps. Use a prepared `LocalRunner(environment=...)`.
- **Diagnostic replay:** When replaying a recorded execution after modifying
  code or resolved software, pass `allow_code_change=True` to
  `replay_execution` (from `artisan.orchestration`) or `--allow-code-change` to
  `artisan execution replay`.
