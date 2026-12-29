# Error Handling

Artisan records execution failures alongside successful work. A step's terminal
status tells you whether downstream work can use its outputs; execution records
and failure logs explain what failed.

---

## Error boundaries

Failures have different outcomes depending on when they occur:

| Boundary | Outcome |
|----------|---------|
| Invalid call or declared input contract | Raises to the caller before a pending step is recorded |
| Input or prepared-software resolution | Records a failed step attempt with a diagnostic |
| Scientific execution | Fails the complete execution unit; successful sibling units follow the outer failure policy |
| Runner and dispatch | Records an infrastructure failure and the available ownership and worker evidence |
| Step completion | Selects accepted results under the failure policy and persists the terminal state |
| Commit failure | Retains the selected commit evidence for inspection or repair |

Recording can itself fail. A failed step need not have a corresponding scientific
execution record when no trustworthy worker result is available. Diagnostics
describe that gap; they do not manufacture a successful or failed scientific
execution. Interrupted commits retain evidence for the recovery process below.

---

## Read the step result

`pipeline.run()` and `StepFuture.result()` return a `StepResult`. It reports the
step's status, duration, error, and counts of execution units. One unit may
process several input artifacts and produce several outputs, so those counts
are not artifact counts. A composite invocation is one complete unit.

Use the result's output references when its status is `succeeded` or `partial`.
Infrastructure failures are reported as failed steps, even when individual
workers finished computation. See [Python API](../reference/python-api.md) for
the public result and provider contracts.

---

## Structured failure identity

`StepResult.status` answers whether the step completed successfully, partially,
or unsuccessfully. Structured error details answer a different question: what
failed and what action might help.

Framework exceptions derived from `artisan.errors.ArtisanError` carry a stable
`code` and an `ArtisanErrorEnvelope`. The envelope combines a readable message
with available context such as the operation, an offending field, suggestions,
and a `recovery_hint`. Automation can branch on the code rather than parse an
error string. The hint suggests a next action; it does not retry or repair work.

Store, artifact-integrity, persistence, lineage, and execution-contract errors
use this hierarchy. Python callers can catch `ArtisanError` at an appropriate
boundary and inspect its `code` or serialize it with `to_dict()`. See
[Python API](../reference/python-api.md) for the exception classes, codes, and
current envelope definition.

When a recorded failure carries an Artisan error, `inspect_failures()` exposes
structured code, recovery hint, offending field, and suggestions alongside the error and
log location. An ordinary exception such as `ValueError` may have no envelope;
its structured columns are then null, while its error text remains available.
Not every result object carries an envelope.

A step can also fail without a failed execution, for example when its inputs are
invalid or its worker crashes. `inspect_failures()` reports each failure once, and
its `scope` column says what failed:

| Scope | One row for |
|-------|-------------|
| `execution` | Each failed execution |
| `unit` | Failed units without an execution record. Units with the same error share a row, and `units` lists their indexes |
| `step` | A step that failed for a reason no other row states |

Only `execution` rows can have an execution ID, structured columns, and a log.

### Failure evidence and logs

Selected execution evidence identifies the attempt, operation configuration,
inputs, and outcome. The terminal step records the aggregate state and counts.
Supported readers expose this evidence through the
[logical commit boundary](storage-and-delta-lake.md#commit-ordering).

Human-readable failure logs include the execution identity and traceback, plus
worker output when the runner captures it. Logs are grouped by the source
execution's UTC start date. Reusing an execution in another run preserves its
original execution and log identity.

See [Inspect Pipeline Results and Provenance](../how-to-guides/inspecting-provenance.md)
for selecting a run and reading failures, or
[Debug Executions](../how-to-guides/debugging-executions.md) for diagnostic replay.

---

(you-control-the-response)=
## You control the response

Choose a failure policy based on whether partial results are usable:

| Policy | Behavior | When to use |
|--------|----------|-------------|
| `continue` (default) | Collect all scientific results, count successes and failures, keep going; on a closed unit infrastructure failure, stop new dispatches and drain healthy active sibling packs before failing the step | Most pipelines -- partial scientific results are valuable, and healthy active work should finish for audit and cache reuse |
| `fail_fast` | Stop and cancel active sibling work on an observed unit failure or infrastructure error; fail the step while preserving finished work for audit | When partial results are meaningless, or failures indicate a systemic problem |

With `continue`, a step with 1,000 execution units and 3 scientific failures
becomes `partial`. The 997 successful units' selected outputs remain available
to downstream steps. If every unit fails, the step becomes `failed` and exposes
no output references. If a unit hits a closed infrastructure failure
(`AssignmentInfrastructureError`), `continue` halts new dispatches and marks
queued and remaining same-pack units failed, lets healthy active sibling packs
drain and commit for audit and cache reuse, and publishes the step as `failed`
with no downstream outputs. Use `StepResult` and `inspect_failures()` to
diagnose it. A [local worker that dies](#when-a-local-worker-dies) costs only the
unit it was running.

With `fail_fast`, any observed unit failure or `AssignmentInfrastructureError`
stops new dispatches, cancels active sibling work immediately, and makes the
step `failed`, so its outputs are unavailable to downstream steps. The failed
execution and any sibling work that already finished are persisted for audit.

Set the policy as a default or override:

- **Pipeline default** -- applies to all steps unless overridden
- **Per-step override** -- applies to a single `run()` or `submit()` call

A composite uses its outer submission's policy. Children have no separate
failure policy, persisted step, or retry boundary.

(when-a-local-worker-dies)=
### When a local worker dies

A segmentation fault, `os._exit()`, or the system's out-of-memory killer can end a
local worker process without a result. A unit that runs past its
[time limit](../how-to-guides/configuring-execution.md#limit-how-long-a-unit-runs)
ends its worker too. With `continue`:

- The unit that was running fails. Its error gives the unit's index, the signal or
  exit code (or `time_limit exceeded`), and the last lines of the worker's error
  output, with known credentials redacted.
- Units that the worker had finished keep their results.
- Units that it had not started run in a new worker, once Artisan has confirmed that
  the old one is gone. A worker that dies before its first unit costs no unit.
- Other workers continue, and the step ends as `partial`.

After three crashes in a row with no successful unit between them, Artisan starts no
more units. Running units finish, the step becomes `failed`, and the units left over
report `not started`.

With `fail_fast`, a crash stops the step like any other failure. If Artisan cannot
confirm that the worker's processes are gone, for example because it died while
running a container, the step fails under either policy and starts no more units.

---

## Failures and caching

Cache policy controls whether a partial step qualifies for whole-step reuse:

| Cache policy | Behavior |
|--------------|----------|
| `all_succeeded` (default) | Cache hit only for a `succeeded` attempt |
| `step_completed` | Cache hit for a `succeeded` or `partial` attempt |

Failed, cancelled, and skipped attempts never qualify. The distinction matters
when you re-run a pipeline after fixing a bug: with `all_succeeded`, a partial
step reuses eligible successful units and executes the remaining units. With
`step_completed`, its accepted successful subset is reused with
`disposition="cache_hit"`.

---

## Empty inputs skip a step

When every input supplied to a step is empty, Artisan skips that step. This can
happen after a filter removes every item or an upstream step produces nothing.
The returned `StepResult` has `status="skipped"` and a reason in
`metadata["skip_reason"]`:

| Reason | Meaning |
| --- | --- |
| `empty_inputs` | Every supplied input was empty |
| `no_outer_work` | Pairing left no work because one of the paired inputs was empty |

A skip affects only the steps that need its outputs. `output(role)` still works
on a skipped result and refers to no artifacts, so a step that receives nothing
else is skipped in turn. Steps on other branches run as usual. An operation that
takes whole streams, such as `Merge`, runs on the inputs that do have artifacts.

`finalize()` counts a skipped step as success, because selecting nothing can be
a valid result. Each entry in its `steps` list has a `skip_reason`, which is
`None` for steps that were not skipped.

---

## Validation errors: fail before work begins

Artisan checks an operation’s declarations when its class is defined. For
example, it can check the allowed parent roles then. Checking which specific
parents an output declares requires the inputs and results of an execution.
See [lineage validation](provenance-system.md#lineage-validation).

When you call `run()` or `submit()`, the pipeline manager validates your inputs
immediately:

- Unrecognized parameter keys
- Unrecognized resource, batching, or tool configuration keys
- Input roles that do not match the operation's declared inputs
- Missing required input roles
- Declared upstream output types that do not match the consuming input role

Invalid parameter values also raise before a pending step is recorded. You can
construct the operation's `Params` directly to validate those values separately.

Checks that read stored inputs, such as identity, content, external locations,
and input pairing, happen during preparation after acceptance and before cache
lookup or dispatch. Failures at this point become failed attempts.
An empty stream does not bypass its declared
role/type checks or the validation of its source. See
[Python API](../reference/python-api.md) for each entry point's documented exceptions.

---

## Subprocess and composite error handling

### Curator operations in subprocesses

The selected runner places a curator in its own worker, as one unit. An error in
`execute_curator`, or in the iterator that it returned, is recorded as a failed unit
with its own execution record. Nothing that the curator produced before the error is
accepted. A killed worker is handled like
[any other local worker](#when-a-local-worker-dies).
If worker or managed command cleanup remains unconfirmed, the step fails and
preserves available workspace and evidence. Output acceptance requires closure.

### Composite operations

A child failure fails its entire composite execution unit. Internal outputs are
not separately committed, and later children do not run. Other units in the
outer step follow its failure policy. For an independent intermediate checkpoint,
submit separate operations or composites as pipeline steps.

For the full composites model, see
[Composites and Composition](composites-and-composition.md).

---

## Cancellation and uncertain cleanup

When you cancel a pipeline, confirmed cleanup produces a `cancelled` step.
An `unknown` cleanup outcome fails the step and hides its outputs. A completed
step can reject cancellation and keep its result.

A request to [cancel one dispatched unit](execution-flow.md#cancel-one-dispatched-unit)
can leave successful sibling outputs available. See
[Cancellation](execution-flow.md#cancellation) for the evidence required to
confirm cleanup locally and on a remote provider.

## Crash recovery

When a controller stops after workers finish sealing results in staging,
`PipelineManager.resume()` verifies and adopts valid seals for an interrupted
non-cancelled step (when this process holds the OS writer lock), publishes the
step if every unit settles, and closes strictly queued downstream `pending`
steps as `skipped` (`skip_reason="controller_interrupted"`). If any unit still
lacks a seal, `resume()` keeps the seals it adopted and blocks until you confirm
worker termination and run `artisan store abandon-step`. Creating a new pipeline
never adopts orphan staging, a cancelled step or unit never adopts an unclaimed
late seal, and `artisan store repair` only finishes results the controller
already selected before the interruption. Incomplete evidence stays in place;
damaged seals, damaged referenced inputs, duplicate seals, or unresolved
ownership prevent unsafe continuation.

Confirm that the old orchestrator has stopped before reopening its roots. See
[Crash recovery](storage-and-delta-lake.md#storage-crash-recovery) for the independent
recovery and preservation flags, and
[explicit repair](../how-to-guides/configuring-execution.md#recovering-from-crashes)
for inspecting evidence or applying recovery separately.

---

## Deciding how to respond

Inspect the terminal step state first, then its failures where present.
Use the preserved evidence to correct inputs or configuration, retry applicable
work, or inspect the store before attempting repair.

---

## Cross-references

- [Error Handling in Practice tutorial](../tutorials/05-errors-and-control/02-error-visibility.ipynb) --
  Runtime failures, failure logs, and FailurePolicy in action
- [Pipeline Cancellation tutorial](../tutorials/05-errors-and-control/03-pipeline-cancellation.ipynb) --
  Pending steps, signal handling, and cancelled step metadata
- [Resume and Caching tutorial](../tutorials/03-caching/01-resume-and-caching.ipynb) --
  How caching interacts with failures during re-runs
- [Coding Conventions: Error Handling](../contributing/coding-conventions.md#error-handling) --
  Implementation patterns and code examples
