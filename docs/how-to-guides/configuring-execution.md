# Configure Execution

Choose a runner for worker placement, declare tool software on operations, and
set batching and persistence policies on pipeline submissions. A submitted
composite uses the same controls as a single operation.

**Prerequisites:** [Build a Pipeline](building-a-pipeline.md).

## Run a local step with a worker limit

This complete example uses built-in operations and a temporary store:

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from artisan.operations.examples import DataGenerator, DataTransformer
from artisan.orchestration import PipelineManager, StepStatus
from artisan.visualization import inspect_step

with TemporaryDirectory() as directory:
    root = Path(directory)
    with PipelineManager.create(
        name="local_configuration",
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
    ) as pipeline:
        source = pipeline.run(DataGenerator, params={"count": 4, "seed": 7})
        assert source.status is StepStatus.SUCCEEDED, source.error
        transformed = pipeline.run(
            DataTransformer,
            inputs={"dataset": source.output("datasets")},
            params={"variants": 1, "seed": 7},
            batch_strategy={"artifacts_per_unit": 2, "max_workers": 2},
        )
        assert transformed.status is StepStatus.SUCCEEDED, transformed.error
        outputs = inspect_step(
            str(root / "delta"),
            transformed.step_number,
            pipeline_run_id=pipeline.config.pipeline_run_id,
        )
        assert outputs.height == 4
```

The transform has two execution units with two inputs each. Each unit has its
own persistence and cache result. `max_workers` limits concurrent workers. Use
persistent paths when you want to keep the results after the example ends.

## Load application definitions in every process

Put custom definitions in an installed application package for reproducible,
cache-eligible runs. Prepared environments (`LocalRunner(environment=...)`,
Modal, and Slurm) require importable code covered by their installed software;
classes defined in `__main__` or only in a notebook are not portable worker
definitions. For rapid local prototyping, bare `LocalRunner()` also forwards
unpackaged modules imported from `sys.path` or `PYTHONPATH` to local workers
(while rejecting `__main__`, nested classes, and modules that shadow installed
distributions, and keeping step software unrecorded for cache reuse).

If your package registers artifact types, pass its trusted registration module
through `PipelineManager.create(..., application_modules=("my_application",))`.
`ARTISAN_LOAD_MODULES` also selects trusted application modules; environment
entries merge ahead of explicit arguments. These choices travel to the
workers. `bootstrap_applications()` loads only the authorized root modules
(without expanding `__artisan_operations__`), keeping worker and store startup
lightweight while `artisan.registry.discover()` uses the same module name to
discover all declared operations. Store readers need the same registrations:

```python
from artisan.registry import bootstrap_applications
from artisan.storage import ArtifactStore

bootstrap_applications(("my_application",))  # Your installed package.
store = ArtifactStore("runs/delta")
```

CLI store readers accept repeatable `--load-module` arguments. Resume and replay
require trusted configuration again: stored module names cannot authorize
imports. A missing registration blocks the artifacts of that type, resuming a run
that wrote them, and store repair. Install and load the required definitions
before you try those again. Other reads and new runs still work.

If registration reports `RETRY_LATER`, retry after the other application
import finishes. If an import failed or Artisan reports that registrations
were rolled back, fix the import problem and restart the interpreter before
retrying. A dependency can remain imported after its registrations were rolled
back.

## Choose a step runner

The built-in default is `LocalRunner()`, which uses the current Python
installation. You can pass a configured runner instance to
`PipelineManager.create(..., default_step_runner=runner)` or override placement
with `pipeline.run(..., step_runner=runner)`. Only `"local"` is a built-in runner
name; provider instances carry their own configuration.

Within a `PipelineManager` run, `LocalRunner` reuses warm worker processes across
steps that share the same isolated worker profile and shuts them down when the
pipeline closes or finalizes. Call `pipeline.close_idle_workers()` to recycle
idle warm workers mid-run (for example, after reloading a local module or
between memory-heavy phases).

A runner controls the whole worker lifecycle, including preprocess and
postprocess. Modal and Slurm use the same submitted operation or composite
contract. Install the `modal` extra to use `artisan.modal`, or install the
separate `artisan-submitit` provider for Slurm. Prepare worker and tool software
explicitly through the runner. See [Run Remote Workers](running-remote-workers.md).

### Allocate resources at the right layer

`runner_resources` describes a worker allocation. A scheduler provider translates
it to its resource request. The local runner validates supported requests and
GPU availability but does not reserve CPU or memory. Provider-specific `extra`
options need their matching runner. For an existing operation `MyOp`, inputs,
and configured runner, the call shape is:

```python
step = pipeline.run(
    MyOp,
    inputs=inputs,
    step_runner=runner,
    runner_resources={"cpus": 4, "memory_gb": 16, "time_limit": "01:00:00"},
)
```

A tool's `environment` controls its command process. It does not select worker
placement or remote hardware. See [Prepare Execute Environments](execute-environments.md).

(limit-how-long-a-unit-runs)=
### Limit how long a unit runs

Set `time_limit` in `runner_resources`, as `HH:MM:SS`. `LocalRunner` times each unit
from its own start, so units that share a worker each get the full limit. A unit
that runs longer fails with `time_limit exceeded`, and Artisan ends its worker as
described in [When a local worker dies](../concepts/error-handling.md#when-a-local-worker-dies).
The limit also ends a worker that stays alive after its last unit, for example because
an operation left a thread running. The finished units keep their results.

Without a `time_limit`, local units can run for any length of time, and
`ModalRunner` gives each call one hour. Other runners apply their own default.

`LocalRunner` applies the limit to creators and composites only. A composite's limit
covers all of its child calls, and the limit of an operation that a unit calls
through `called_operations` is not applied separately. If a unit is running a
container command when its limit passes, Artisan cannot confirm that the container
stopped, so the whole step fails.

## Control batching

`artifacts_per_unit` partitions the inputs. `units_per_worker` packs compatible
units into a worker that processes them sequentially. For 100 inputs, a unit size
of 10 and a worker pack size of 2 gives 10 units in five worker assignments:

```python
step = pipeline.run(
    MyOp,
    inputs=inputs,
    batch_strategy={
        "artifacts_per_unit": 10,
        "units_per_worker": 2,
        "max_workers": 2,
    },
)
```

This fragment continues with your operation and inputs. Increasing worker packing
reduces dispatch overhead without merging the units' cache or persistence results.
Larger units increase the amount of work affected by a unit failure.

A unit can contain several execute calls. Creators normally dispatch once per
input, slicing values marked with [`PerArtifact`](writing-creator-operations.md#creator-preprocess)
and sharing unmarked values. Set `per_artifact_dispatch=False` on a creator
that intentionally executes on its full prepared batch.

## Set and override operation defaults

Operations and composites can declare `runner_resources`, `batch_strategy`, and
`group_by` defaults. Command operations can also declare `tool` defaults.
Submission overrides use the fields you supply, as mappings or typed models.
Omitted fields keep their defaults. `None` as the whole option means no override;
an explicit `None` inside a patch resets a nullable field. Resource `extra`
mappings are supplied as a whole, so include the entries you want to keep.
Omitted `group_by`, including `group_by=None`, keeps the authored grouping.

For a composite with four CPUs and 16 GiB declared, overriding only
`runner_resources={"memory_gb": 32}` keeps four CPUs. Likewise, overriding worker
packing keeps its authored scientific unit size. See the
[composite defaults example](writing-composite-operations.md#declare-step-defaults).

Composite defaults apply to the outer submitted boundary. Artisan does not
combine child resource requests. A nested composite's own outer defaults are
not reapplied inside `ctx.call`; the parent controls the boundary. Its children
keep their declared tool environments and creator invocation behavior.

## Select an external tool environment

Declare `environment = Environment.from_pixi(...)` on a command operation.
Choose Pixi, Docker, or Apptainer through the configured runner's `tool_backend`.
The [environment guide](execute-environments.md) covers preparation and launchers.
Operations without a separate declaration intentionally inherit worker software.

### Keep managed commands in the foreground

Use Artisan's `run_command` for commands that belong to an execution. The worker
retains ownership of managed descendants and waits for their cleanup before
accepting success. Join operation threads and nested commands before returning
from a phase. Direct subprocesses or external services outside the managed
contract do not become owned merely because an operation started them.

See [Cancellation](../concepts/execution-flow.md#cancellation) for pipeline-wide
requests and [Cancel one dispatched unit](../concepts/execution-flow.md#cancel-one-dispatched-unit)
for requests that target a specific unit in a worker.

## Set failure policy

`FailurePolicy.CONTINUE` lets independent units finish after scientific
failures (`AssignmentExecutionError`). With confirmed worker cleanup, a mix of
successes and failures gives a `StepStatus.PARTIAL` step whose successful
outputs can feed later steps. When a closed unit infrastructure failure
(`AssignmentInfrastructureError`, such as input staging or output upload
failure) occurs under `FailurePolicy.CONTINUE`, Artisan stops dispatching new
packs, marks queued units failed without launching them, lets already-active
sibling packs finish and commit their accepted unit results for cache reuse on
retry, and terminates the step as `StepStatus.FAILED` (exposing no downstream
outputs). A local worker that dies fails only the unit it was running, unless
workers keep dying.

`FailurePolicy.FAIL_FAST` stops further work after any observed failure. The
failed step exposes no downstream outputs. The store keeps failure evidence and
any unit results it already accepted. Check the returned `StepResult.status`
for the outcome. See [failure policies](../concepts/error-handling.md#you-control-the-response).

## Set cache policy

Persistent cache reuse requires a prepared worker environment. The default bare
`LocalRunner()` observes the current interpreter and disables
`software_cacheable`, so its steps run every time. A later step with a prepared
runner is still reused when those steps produce the same content again. Use a
prepared `LocalRunner(environment=...)` to reuse the local steps too; see
[environment preparation](execute-environments.md).

Whole-step reuse and individual successful-unit reuse are separate:

| Policy | Eligible whole-step result |
| --- | --- |
| `CachePolicy.ALL_SUCCEEDED` | A succeeded attempt |
| `CachePolicy.STEP_COMPLETED` | A succeeded or partial attempt |

Use the enum from `artisan.schemas`, at pipeline creation or per submission.
Failed, cancelled, skipped, and diagnostic replay attempts are not whole-step
cache candidates. A partial whole-step hit keeps its partial status and exposes
its accepted outputs.

### Inherit policy through composites

A composite has the policy of its outer submission. Children have no separate
cache policy or checkpoint. Choose separate pipeline steps when you want to reuse
an intermediate independently.

### Retry unsuccessful execution units

With two successful units and one failure, `STEP_COMPLETED` can reuse the partial
step. `ALL_SUCCEEDED` instead reuses eligible successful units and runs the missing
unit again. Neither policy treats a failed unit as successful.

### Bypass caching and resume

Use `skip_cache=True` to force execution. A definition with `cacheable=False`
disables reuse for its submitted boundary, including an outer composite containing
it. Software identity, scientific parameters, the content, roles and order of the
inputs, and the compiled composition determine eligibility. Which earlier step or
run produced an input does not, and neither does worker packing. A step after one
that ran again is therefore reused when it receives the same content in the same
order. Resume retains already accepted outcomes and uses the supplied policy
for new submissions.

### See why a step ran again

The run output ends each step row with the reason its units were not reused.
A step also stores the counts in `StepResult.metadata["cache_reuse"]`, and run
status returns them as `cache_reuse`. The counts add up to the number of units. A
curator step has one unit.

| Count | Meaning |
| --- | --- |
| `reused` | Units taken from an earlier result |
| `disabled` | `skip_cache` was set for the step or the run |
| `operation_not_cacheable` | The operation, or one inside the composite, sets `cacheable = False` |
| `software_not_qualified` | The runner does not record its software |
| `searched_store` | The curator read more of the store than its inputs, so its result can change when the store does |
| `no_match` | None of the above |
| `stopped_before_reuse` | A reusable result was found, but the step stopped before recording the reuse |

A step reused as a whole has no counts, because its `cache_hit` disposition
says that everything was reused. A step that stopped before looking for earlier
results has no counts either. `Filter` declares `cacheable = False` because
earlier steps outside its inputs can add metrics, so its units report
`operation_not_cacheable` (whereas `searched_store` applies to cacheable
curators that query the store beyond their declared inputs). See
[when a curator is reused](writing-curator-operations.md#when-a-curator-is-reused).
At the end of a run, one line says how many steps cannot be reused later because
their runner does not record its software.

For `no_match` units, `artisan reuse` (or `artisan.visualization.explain_reuse`
in Python) compares the step with the most recent earlier attempt of the same
operation, preferring one with the same step name:

```bash
artisan reuse RUN_ID --delta-root runs/delta --step STEP_NAME --json
```

It names the settings and input roles that differ, without their values. For
software it can only say that it changed.

## Submit work while keeping the caller available

`pipeline.submit` freezes the call and records a pending step, then returns a
`StepFuture`. Its `.output(role)` can wire a downstream submission. Call `.result()`
for its `StepResult`, or use `pipeline.run` to submit and wait in one call. Use
the manager as a context manager so owned workers are closed on exit.

## Keep working files for diagnosis

Set `working_root` and `preserve_working=True` when creating a pipeline to retain
local scratch. Use `preserve_staging=True` separately for staged results. These
settings preserve evidence; they do not keep processes running after closure.

### Recovering from crashes

Resume the selected run to validate and adopt completed `done.json` results for
the same pipeline's interrupted non-cancelled step (when this process holds the
OS writer lock). If every unit settles, `resume()` publishes the step with its
recorded failure policy and closes strictly queued downstream `pending` steps as
`skipped` (`skip_reason="controller_interrupted"`). Creating a new run never
adopts orphan staging, and a cancelled step never adopts late staged outputs.

Inspect the store or sweep orphaned rows from interrupted commits:

```bash
artisan store repair --delta-root runs/delta --staging-root runs/staging
artisan store repair --delta-root runs/delta --staging-root runs/staging --apply
artisan store gc --delta-root runs/delta
artisan store gc --delta-root runs/delta --vacuum
```

Supply `--files-root` for separately configured local external-file storage and
`--storage-config` for an explicit local `StorageConfig` JSON file
(`protocol="file"`; non-local protocols and store URIs are rejected).
`artisan store repair` inspects the store read-only by default and cleans stray
temporary/staging state with `--apply`. `artisan store gc` deletes orphaned
provenance/artifact rows (whose unit never reached `orchestration/units`) and
unreferenced carrier files while keeping all committed, failed, and replayable
inputs; pass `--vacuum` to also remove expired physical Parquet files. On an
incompatible manifest, both commands leave files unchanged and exit with status
1; in Python, `repair_store()` raises `IncompatibleStoreError`.

If a run still contains an unfinished `pending`/`running` step whose units did
not all seal, a `running` step without admission, or a terminal step with
`cancellation_status=unknown`, verify that all local and remote worker processes
have exited, run `artisan store repair --apply` if any already-selected winners
need completion, and then explicitly abandon or resolve the step before calling
`PipelineManager.resume()`:

```bash
artisan store abandon-step \
  --delta-root runs/delta \
  --staging-root runs/staging \
  --step-run-id STEP_RUN_ID \
  --confirm-terminated \
  --reason "Confirmed all worker processes stopped after driver interruption"
```

When Modal dispatch receipts exist for the step, `abandon-step` checks Modal
before mutating the store and refuses if any remote parent or callback call is
still active (pass `--skip-remote-check` only when remote inspection is
unavailable after independently confirming termination). For a non-cancelled
`running` step when this process holds the OS writer lock (without
`--take-over`), `abandon-step` adopts valid staged seals first, reports any
damaged or duplicate seals in `refused_seals`, fences only the remaining
unsettled units, and preserves already-committed winning units and pre-crash
unit failures. If every unit settles cleanly without abandonment fences (and not
under whole-step reuse or cancellation), the step publishes with its recorded
failure policy without setting `abandoned_by_operator` in `StepResult.metadata`,
while keeping the abandonment audit under `_artisan/diagnostics/abandonment/`.
Already-accepted unit winners remain committed and are automatically reused from
cache when the resumed pipeline re-submits the step.

### A store that another process is writing

One process writes to a store at a time. A second one that creates or resumes a
pipeline, replays an execution, applies repair, or abandons a step stops with
`StoreInUseError`:

```text
This store is being written by run 'campaign_20260309_091402_5f0c1a2b' (process
4121 on 'node-3', since 2026-03-09 09:14:05 UTC). Wait for it to finish, or stop
it first.
```

- **The other run is still working:** wait, or use another store. You can inspect
  the store meanwhile, because reading never waits for a writer.
- **The other run is finished, but its process is still open,** for example in a
  notebook: call `pipeline.finalize()` or `pipeline.close()` there, or stop that
  process. A `with` block does this for you, also after an error or Ctrl-C.
- **The other process no longer responds:** stop it. Its lock goes with it, even
  after `kill -9`, so there is no lock file to delete. Then abandon its step as
  above.
- **You cannot reach it,** for example because its host is gone: confirm that the
  controller and the step's workers have stopped and can never continue, then add
  `--take-over` to `abandon-step`. That command ignores the lock and skips seal
  adoption. Never use it for a process that is only paused and may continue. If
  the old controller continues anyway, the step stays abandoned. Other writes to
  the store stay refused until the lock is released.
- **`abandon-step` asks for a repair:** the controller stopped while it was saving
  results, and `--take-over` cannot skip that. Stop the old process first, because
  `repair --apply` is refused while it holds the store. Then run
  `artisan store repair --apply`, and abandon the step if it is still unfinished.

Several pipelines in one process can use one store, one after another or at the
same time.

Some shared filesystems reject file locks. Artisan then warns once, continues
without this protection, and skips automatic seal adoption and `pending` step
auto-close. Others apply a lock only within one host, which Artisan cannot
detect. In both cases, make sure yourself that only one process writes.
