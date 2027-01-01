# Pipeline Execution, Policies, and Preparation

Use this reference alongside `SKILL.md` for complete pipeline wiring, execution
policies, software preparation, and store recovery patterns.

## Minimal pipeline and step wiring

```python
from pathlib import Path

from artisan.operations.examples import (
    DataGenerator,
    DataTransformer,
    MetricCalculator,
)
from artisan.orchestration import PipelineManager, StepStatus

run_root = Path("runs").resolve()
with PipelineManager.create(
    name="quickstart",
    delta_root=str(run_root / "delta"),
    staging_root=str(run_root / "staging"),
) as pipeline:
    generated = pipeline.run(
        DataGenerator, name="generate", params={"count": 5, "seed": 42}
    )
    assert generated.status is StepStatus.SUCCEEDED, generated.error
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
```

- **Exact output references and artifact IDs:** Wire steps with
  `StepResult.output(role)` or `StepFuture.output(role)`. Call
  `pipeline.artifact_ids(step_or_ref, role=None, *, step_number=None)` to read
  committed artifact IDs without hydrating payloads. `pipeline.output(name, role)`
  selects the highest matching `step_number` (including after append-only
  `resume()` retries at `max(step_number) + 1`; pass `step_number=` to pin a
  position). Read the run ID from `pipeline.config.pipeline_run_id` and step
  summaries from `finalize()["steps"]` (`"step_name"`, `"status"`,
  `"skip_reason"`).
- **Cross-run reuse in the same store:** Use
  `pipeline.get_step(step_number, pipeline_run_id=...).output(role)`. Lookup is
  read-only and does not resume the source run. Wait on any pending future owned
  by another manager before submitting consumers.
- **Ingestion:** Bring external files into the store with a concrete curator
  such as `IngestCSV` (`artisan.operations.curator`); `IngestFiles` is an
  abstract base class for custom ingesters and is not directly runnable. Pass
  raw paths either as a list (`inputs=[str(p) for p in paths]`) or as a role
  dict (`inputs={"file": [Path(p) for p in paths]}`).
  Cross-store `IngestPipelineStep` requires local source roots and local storage
  (`require_local_storage()` rejects remote store URIs); its dynamic output
  roles are named after singular `artifact_type` (for example, `"csv"` or
  `"metric"`), accessed via `result.output(artifact_type)`.
- **Filter self-matching:** `Filter` matches descendant metrics by lineage and
  also supports 0-hop self-filtering when `MetricArtifact`s are passed directly
  as `passthrough`.
- **Direct unpersisted calls:** Use `run_operation` or `Executor` from
  `artisan.execution` for exploratory loops that do not need a durable store.

## Runners, batching, caching, and failure policies

### Local runners and software preparation

- `LocalRunner()` observes the current Python interpreter and sets
  `software_cacheable = False`, so its creators and curators run every time. A later
  step is still reused when it receives the same content in the same order. Use a
  prepared `LocalRunner(environment=...)` to reuse the upstream steps too.
- Call `runner.prepare(Definition, ...)` explicitly before running steps that
  declare a command `Environment.from_pixi(...)` or require a prepared worker
  environment. Pass the same `params` (if composition depends on them) and the
  exact same `called_operations` mapping to both `prepare()` and submission.
- Containerized local command execution uses the same operation `Environment`
  declaration with `LocalRunner(tool_backend="docker", docker=DockerRuntime(...))`
  or `tool_backend="apptainer"` (with `ApptainerRuntime(...)` and a base image).
- Set `PIXI_OFFLINE=true` to restrict native Pixi preparation to already cached
  packages.

For local pure-Python PEP 517 packages (`hatchling`, `setuptools`, `flit_core`,
`uv_build`, etc.) whose dependencies are already satisfied by the base
`pixi.lock`, layer them onto the base worker environment with `extra_packages`
instead of modifying `pixi.lock`:

```python
from pathlib import Path

from artisan.orchestration.runners import LocalRunner
from artisan.schemas import Environment

worker_env = Environment.from_pixi(
    Path("/abs/path/to/base/pyproject.toml"),
    name="default",
    extra_packages=(Path("/abs/path/to/my_experiment"),),
)
runner = LocalRunner(environment=worker_env)
runner.prepare(MyOperation)
```

### Batching and overrides

```python
from artisan.schemas import BatchStrategy, CachePolicy, FailurePolicy, RunnerResources

resources = RunnerResources(cpus=4, memory_gb=16, time_limit="01:00:00")
batch = BatchStrategy(artifacts_per_unit=10, units_per_worker=2, max_workers=2)
```

- `artifacts_per_unit` defines the scientific persistence and cache boundary.
- `units_per_worker` packs sequential units onto one worker assignment without
  merging their cache keys or accepted results.
- `time_limit` has no default. `LocalRunner` applies it to each creator unit and
  fails a unit that runs longer; curators have no local limit. Modal uses one hour
  when it is unset.
- Submission overrides (`runner_resources`, `batch_strategy`, `group_by`) patch
  only supplied fields over operation or composite defaults; `None` as the whole
  option keeps the default, while `None` inside a mapping resets a nullable
  field. `RunnerResources.extra` is replaced as a whole when supplied.

### Pairing inputs

`ZIP`, the default, pairs by position. The step fails if recorded ancestry shows
a wrong pair, usually because `Filter` or `Merge` reordered one input or the inputs
lost different items. It cannot find a wrong pair when the right partners of both
items are missing, so do not rely on it to align filtered streams. In a
refinement loop, `ZIP` pairs items made from the same round's design in order.
`ANCESTOR_DESCENDANT` pairs two input roles when one descends from the other,
not two parallel outputs of a common parent; in a loop whose rounds start from
the last structure, it pairs structures with the next round's scores.
`COMMON_ANCESTOR` pairs `k >= 2` parallel branches descending from shared
ancestors (diamonds, including asymmetric depths, `Filter`/`Merge` passthroughs,
and `1:1`/`1:N` fan-out), dropping unmatched orphans with a warning while
rejecting `N:M` fan-out and directed parent-child or iterative-loop streams.
`NAME` pairs inputs with the same file name stem. All three fail when nothing
matches. Otherwise pair inputs before filtering or merging. To keep a
deliberate order that `ZIP` refuses, pass one input as a list of registered
artifact IDs.

### Caching and failure semantics

| Policy | Behavior |
| --- | --- |
| `CachePolicy.ALL_SUCCEEDED` | Reuses whole-step succeeded attempts; for partial history, reuses eligible succeeded units and retries missing ones. |
| `CachePolicy.STEP_COMPLETED` | Reuses succeeded or partial whole-step attempts (preserving partial status and accepted outputs). |
| `skip_cache=True` | Forces recomputation for that submission. `cacheable=False` on a definition (or child inside a composite) disables reuse for the whole submitted boundary. |
| `FailurePolicy.CONTINUE` | Allows independent units to complete after scientific unit failures (`StepStatus.PARTIAL`). On a closed unit infrastructure failure (`AssignmentInfrastructureError`), stops dispatching new packs, fails queued units, drains active sibling packs so accepted unit results commit for cache reuse on retry, and finishes the step as `StepStatus.FAILED`. When a local worker dies, only the unit it was running fails and units it had not started run in a new worker; three crashes in a row without a successful unit between them fail the step. |
| `FailurePolicy.FAIL_FAST` | Stops further work after any observed failure; exposes no downstream outputs while keeping failure evidence and already-accepted unit results. |

## Configured calls, remote runners, and recovery

- **Configured creator calls (`CalledOperation`):** Bind callback targets in
  `called_operations={"key": CalledOperation(Target, params=...)}` and supply
  the same mapping to `runner.prepare(...)` and `pipeline.run(...)` /
  `pipeline.submit(...)`. On `ModalRunner`, omit worker-compatible in-process
  callees from `callback_app_names` and use `callback_app_names` (or the derived
  `<app_name>-cb-<key>` default) for foreign-tool `CallbackWorker` apps.
- **Remote providers:** Modal (`artisan.modal.ModalRunner`, see
  [modal-execution.md](modal-execution.md)) keeps the authoritative store local
  on the controller and transfers unit inputs/outputs over an ephemeral Modal
  volume; Slurm (`artisan-submitit`) requires node-visible access to the shared
  authoritative store and managed files. Keep driver/provider credentials in the
  controller environment only — workers remain store-blind.
- **Application definitions:** Pass `application_modules=("my_application",)` on
  `PipelineManager.create`, `PipelineManager.resume`, and `runner.prepare`, and
  use `bootstrap_applications(("my_application",))` or `--load-module` when
  reading, inspecting, repairing, or replaying the store.
- **Diagnostics and store repair:** Set `preserve_working=True` or
  `preserve_staging=True` only when retaining local scratch for diagnosis. To
  inspect or finish claimed publications after a crash (with writers stopped):
  ```bash
  artisan store repair --delta-root runs/delta --staging-root runs/staging
  artisan store repair --delta-root runs/delta --staging-root runs/staging --apply
  ```
