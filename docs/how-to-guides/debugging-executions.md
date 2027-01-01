# Debug a Recorded Execution

Replay one recorded execution with fresh diagnostic IDs and retained working
files. The original result stays unchanged, and diagnostic attempts cannot supply
ordinary cache hits.

**Prerequisites:** A supported store, an execution ID from
[failure inspection](inspecting-provenance.md#diagnose-failures-and-timing), and
the operation definitions installed in the selected worker environment.

## Replay an execution

Supply the original store binding. By default, replay resolves the recorded
operation (along with composite children and configured `called_operations`
recursively) from active registries or by importing its recorded definition;
pass `operation=...` and `definitions=(...)` only when you want to override
the resolved class explicitly. This fragment replays a recorded `DataGenerator`
execution. Use absolute paths for local Delta, staging, and managed file roots
so the worker can find them from its own working directory.

```python
from pathlib import Path

from artisan.operations.examples import DataGenerator
from artisan.orchestration import replay_execution

delta_root = str(Path("runs/delta").resolve())
result = replay_execution(
    execution_run_id,
    delta_root=delta_root,
    operation=DataGenerator,
    working_root=Path("debug/work").resolve(),
    staging_root=str(Path("debug/staging").resolve()),
)
print(result.step_result.status)
print(result.execution_run_id)
print(result.diagnostic_roots)
```

Pass `operation=MyComposite` and `definitions=(...)` only when overriding the
recorded classes explicitly. Supply trusted registration modules through
`application_modules` when stored inputs include custom domain artifact types.

Artisan creates fresh working and staging children and records a new diagnostic
run in the same store. Replay preserves the captured input occurrences, ordering,
pairing, and explicit association context. Missing or inconsistent source evidence
fails before scientific execution.

## Select an execution ID

Use `execution_run_id` from an execution record or failure report:

```bash
artisan failures --delta-root runs/delta --json
```

Only failures with `execution` scope have an ID to replay. Failures with `unit` or
`step` scope have no recorded execution; read their `error` instead.

A pipeline or step ID does not identify one unit. For a composite, select its
outer execution ID; internal calls are part of that same recorded boundary.

## Choose diagnostic destinations

`--operation` is optional on the CLI (defaults to the recorded definition).
This command assumes the selected software matches the recorded execution. If
the CLI reports a change, see
[Handle changed code and dependencies](#handle-changed-code-and-dependencies).

```bash
artisan execution replay EXECUTION_RUN_ID \
  --delta-root "$PWD/runs/delta" --debug-root "$PWD/debug/case-17" --json
```

Pass `--operation MODULE:CLASS` or repeatable `--definition MODULE:CLASS` only
when explicitly overriding the resolved operation, composite children, or
configured callees. Use `--load-module MODULE` for trusted registrations when
replayed inputs use custom domain artifact types. `--debug-root`
chooses the parent for fresh local working files. Use `--files-root` when the
source store's managed artifact files live outside the default sibling `files`
directory.

Diagnostic destinations must not overlap the store or an existing source
sandbox.

## Supply omitted configuration explicitly

Replay evidence omits the values of private environment variables. Restore reported
runtime slots with `--runtime KEY=ENVIRONMENT_VARIABLE`, or with `runtime_replacements`
in the Python API, which accepts the actual values.

Only recorded omitted slots accept replacements. Parameters cannot contain
credentials; see
[Supply credentials safely](#supply-credentials-safely). Replacement
sensitivity carries into new framework diagnostic records. Raw tool output and
operation-produced files can contain whatever the operation writes and are
outside that filtering guarantee.

(handle-changed-code-and-dependencies)=
## Handle changed code and dependencies

Install the selected operation and dependencies before replay. For an external
provider, pass its configured runner instance as `step_runner`; recorded provider
names cannot reconstruct credentials or deployment configuration. The CLI's
`--local-runner` explicitly selects bare local execution. To prepare and target
a worker Pixi environment directly from the CLI, pass `--worker-manifest
<path/to/pixi.toml>` (with optional `--worker-env <name>` and repeatable
`--extra-package <dir>`). Prepare any other required tool environments
beforehand.

Replay checks operation identity and selected software. An observed local worker
also captures its inherited environment, which can differ in a fresh process.
If replay reports `Selected replay software changed`, use the recorded software
or explicitly authorize the current selection for a diagnostic run. Pass
`allow_code_change=True` in Python or add `--allow-code-change` to the CLI command.
Replay still requires trusted imports, captured snapshots, and valid input and
store evidence. Worker entry verifies the selected installed code.

(verify-replay)=
## Verify

Check both execution and diagnostic coverage:

```python
from artisan.orchestration import StepStatus

assert result.step_result.status is StepStatus.SUCCEEDED
assert result.diagnostic_status == "complete"
print(result.diagnostic_errors)
print(result.reproducibility_notes)
```

A failed operation can still have a new execution ID and useful evidence. The
execution ID may be absent when work never produced an accepted record.
Diagnostic coverage is reported separately as complete, incomplete, or unavailable;
missing diagnostics do not establish that no command ran.

If replay cannot establish worker closure, it raises during finalization and
retains ownership and the available evidence. A returned diagnostic result and
its coverage describe the replay after finalization. See
[managed command ownership](configuring-execution.md#keep-managed-commands-in-the-foreground).

A curator reads the store as it is when the replay starts. Its queries, external
files, network reads, and randomness are not historical snapshots. Replay verifies
captured framework context; it cannot promise identical output when external
state changes.

## Inspect provider logs

Provider logs can arrive after an execution has finished or after its staging
has been cleaned. Read the exact execution's log independently:

```python
from artisan.visualization import inspect_worker_log

print(inspect_worker_log(delta_root, execution_run_id))
```

Logs are stored under `_artisan/worker_logs/<execution_run_id>.log` in the Delta
root and can also be read for uncommitted or failed executions. Use persisted
lifecycle and execution records to determine the outcome. Log delivery is best
effort and does not change recovery eligibility.

If the store uses a custom managed files location, pass `files_root` to this
reader and to `inspect_commands`.

## Inspect execution diagnostics

Every executed local or remote unit writes bounded, redacted diagnostics to:

```text
<delta_root>/_artisan/diagnostics/<assignment_id>/<attempt>/<generation>/<delivery_id>/execution.json
```

`execution.json` stores a `DeliveryDiagnostics` JSON record covering:

- **Outcome and timings:** delivery identity, start timestamp, `outcome`
  (`success`, `science`, `infrastructure`, `cancelled`, or `ownership`), cleanup
  state (`closed` or `unknown`), total duration, and per-invocation phase
  timings (`invocations`).
- **Commands and tool output:** each invocation's `command_recording` and
  bounded, redacted `tool_output`. During command execution, Artisan captures
  `stderr` and `stdout` in chronological arrival order into
  `<sandbox_root>/tool_output.log`; after confirmed cleanup, it retains up to
  the last 500,000 characters in `execution.json` on both success and failure.
  Separate human-readable failure logs for closed scientific failures live under
  `<runs_dir>/logs/failures/...`.
- **Observed GPU host (`gpu_host`):** `ObservedGPUHost` records `device_count`,
  `driver_version`, and sorted `device_models` reported by `nvidia-smi`,
  without exposing physical GPU UUIDs or host paths.
- **Observed placement (`execution_resources`):** `ExecutionResourcesObservation`
  records provider placement (`provider`, `milli_cpu`, `memory_mb`,
  `gpu_count`, `gpu_type`, `timeout_seconds`, and `image_id`).

Both `gpu_host` and `execution_resources` are observational only and do not
enter scientific cache keys. Cache hits do not spawn workers or write new
`execution.json` files; diagnostics remain attached to the original producing
execution. `PublicationExport` omits `_artisan/diagnostics/`.

Read the validated `DeliveryDiagnostics` record — including captured command
`stdout`/`stderr` in `invocations[i].tool_output` — with
`inspect_delivery_diagnostics()`:

```python
from artisan.visualization import inspect_delivery_diagnostics

diag = inspect_delivery_diagnostics(delta_root, execution_run_id)
if diag is not None:
    for invocation in diag.invocations:
        print(invocation.call_path, invocation.operation_name)
        print(invocation.tool_output)
```

Use `inspect_delivery_diagnostics()` when you need captured command output:
`inspect_commands()` omits `tool_output`, and `inspect_worker_log()` returns
`None` for normal local runs that do not write separate provider logs under
`_artisan/worker_logs/`.

## Monitor in-step progress

Inspect durable unit-level progress and live elapsed time while a step is
running (human output prints a compact per-step table; add `--json` for full
per-step diagnostics including `step_run_id`, `cache_reuse`, and
`active_progress`):

```bash
artisan status --delta-root runs/delta --run "$RUN_ID"
artisan status --delta-root runs/delta --run "$RUN_ID" --json
```

In Python, call `run_status(delta_root, run_id)` from `artisan.orchestration`
or `inspect_pipeline(delta_root, pipeline_run_id=run_id)` from
`artisan.visualization`. For `running` steps, Artisan computes
`total_units`, `accepted_units`, `reused_units`, `failed_units`, and
`running_units` directly from persisted admissions and assignment decisions
without hydrating artifact payloads. `dispatched_units` reports how many
unsettled units currently have active provider dispatch receipts. Terminal
steps report durable unit counts and durations (including `failed` and
`cancelled` steps), and `inspect_pipeline` renders a concise `progress` column.

### Emit single-unit in-flight progress (`ARTISAN_PROGRESS_FILE`)

Long-running single units (both native Python phases and isolated command
subprocesses) can emit bounded diagnostic heartbeats to the path given by the
reserved environment variable `ARTISAN_PROGRESS_FILE` (located under
`command-runtime/progress.json`, outside `execute_dir`, so output collection
never captures it):

- **Python operations:** call `report_progress(...)` from
  `artisan.execution.progress`.
- **Isolated command tools (stdlib-only):** write an atomic JSON file
  (tempfile + `os.replace`) to `os.environ["ARTISAN_PROGRESS_FILE"]` with
  `schema_version: 1`, `sequence`, `updated_at` (ISO-8601 UTC), `phase`
  (<= 64 chars), optional `message` (<= 256 chars), `current`/`total`
  (non-negative ints), `unit` (<= 32 chars), and up to 16 flat scalar
  `metrics` (finite floats only, total payload <= 4,096 UTF-8 bytes).

```python
from artisan.execution.progress import report_progress

report_progress(
    "checkpoint",
    message="Evaluating batch candidates",
    current=40,
    total=60,
    unit="step",
    metrics={"seed": 101},
)
```

Even without operation-level instrumentation, Artisan emits coarse lifecycle
transitions (`setup`, `preprocess`, `execute`, `postprocess`) and callback
transitions (`callback_running:<key>`, `callbacks_completed`). The controller
validates, redacts runtime secrets, mirrors heartbeats to
`<delta_root>/_artisan/diagnostics/progress/<step_run_id>/unit-<unit_index>.json`,
and surfaces up to 5 active units per step in `RunStepStatus.active_progress`
(with `active_progress_omitted` counting any remainder). Progress files are
strictly diagnostic: malformed or oversized payloads are ignored without failing
execution, never affect cache keys or artifact digests, and are excluded from
`PublicationExport`.

## Inspect commands from an execution

From the command line, inspect execution metadata, recorded commands, captured
`tool_output` (tail-bounded in human output, untruncated under `--json`), and
in-process callbacks in one step:

```bash
artisan execution inspect EXECUTION_RUN_ID --delta-root runs/delta
artisan execution inspect EXECUTION_RUN_ID --delta-root runs/delta --json
```

In Python, after an execution commits, read the commands it attempted:

```python
from artisan.visualization import inspect_commands

evidence = inspect_commands(delta_root, execution_run_id)
print("Coverage:", evidence["status"])
groups = [
    (invocation["call_path"], invocation["recording"])
    for invocation in evidence["invocations"]
]
for call_path, recording in groups:
    for command in recording["commands"]:
        print(call_path, command["sequence"], command["argv"], command["outcome"])
```

`requested_argv` contains the requested arguments; `argv` includes the actual
Local, Pixi, Docker, or Apptainer wrapper. Each record includes the worker's
working directory, declared tool, environment identity, outcome, and exit code.
An observed Python-only invocation has a complete, empty command list.

Executions group commands by invocation and composite call path; a curator has one
invocation. Read command `invocation` and `sequence`
within their recording, not as indices shared across groups. Commands in separate
execution units can overlap; their positions do not represent a shared clock or
completion order. Recording covers `run_command`
and Artisan's invocation helpers, including preprocessing and postprocessing.
Commands from operation threads share the invocation's recording; join those
threads before returning from the phase. Direct `subprocess` calls are outside
this capture scope.

### Check whether evidence is complete

Check the top-level `status` before interpreting an empty list. A null
`omitted_invocations` means the execution's diagnostics are unavailable; a
positive count means some invocation groups were omitted. Within each recording,
`missing_invocations`, `omitted_commands`, and `omitted_missing_invocations`
describe incomplete evidence. An unavailable recording does not prove that the
worker launched no command.

Command recordings and execution diagnostics have size limits. Truncation keeps
an ordered prefix and makes coverage partial. Inspection reads the selected
execution's evidence; it never reconstructs missing commands from logs.

(supply-credentials-safely)=
### Supply credentials safely

Step settings are stored permanently, so Artisan refuses a
step whose parameters or tool fields contain a credential. The check covers
configured calls too, including the defaults, examples and allowed values of
their parameters. The error names each setting and any
environment variable whose value it contains, but never shows the value. With a
plain `LocalRunner()`, set the credential as an environment variable and read it
in the operation's Python code. Prepared and remote workers do not receive your
environment variables.

Artisan recognizes a credential in your environment by a name such as
`SERVICE_TOKEN` or `DB_PASSWORD` together with a value of at least eight
characters that is not a number or a flag word. Settings such as
`TOKENIZERS_PARALLELISM=false` and `MAX_TOKENS=8` therefore change nothing.
Shorter credentials are not recognized, so declare them as described below.

In commands, prefer environment variables or recognizable credential flags such
as `--token` and `--password`. For opaque values, pass `sensitive_values` to
`run_command`:

```python
from artisan.utils import run_command

result = run_command(
    environment,
    ["tool", "--custom-option", credential],
    cwd=work_dir,
    sensitive_values=(credential,),
)
```

Recording removes explicit environment values, inherited credential values,
recognized credential arguments, and URL capabilities from diagnostic copies.
Variables that a runner adds to say where a unit runs, such as a SLURM job ID,
stay readable.
Ephemeral command-owner authentication values are also protected, including
aliases and values otherwise declared public. They are never restored from a
replay snapshot.
`redacted_fields` identifies affected fields; `required_environment` lists known
variable names that may require fresh credentials. Subprocess arguments and
successful return values keep their original values. Raw tool output files and
live stdout are not secret-filtered; arbitrary unknown positional secrets cannot
be inferred reliably.

Stored arguments can contain placeholders, and worker paths can disappear. Use
command evidence for diagnosis; use execution replay to reconstruct an operation.

---

## Cross-references

- [Execution Flow](../concepts/execution-flow.md) — dispatch, execution, and commit
- [Configuring Execution](configuring-execution.md) — command inspection and preservation
- [Glossary](../reference/glossary.md) — execution and artifact terminology
