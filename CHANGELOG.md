# Changelog

User-facing changes are recorded here using
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- See why a step ran again. The run output gives each step's reason, each step
  counts reused and recomputed units in
  `StepResult.metadata["cache_reuse"]`, and `artisan inspect run explain_reuse`
  names the settings and inputs that differ from the previous attempt. Curator
  operations can no longer set a `cache_reuse` metadata key. See
  [why a step ran again](docs/how-to-guides/configuring-execution.md#see-why-a-step-ran-again).
- Ask which run and settings produced a result. `read_history` in
  `artisan.visualization` lists the accepted outputs of every run in a store,
  with the `query_history` inspection and the `artisan_query_history` MCP tool
  returning the same rows. See
  [finding the settings behind a result](docs/how-to-guides/inspecting-provenance.md#find-the-settings-behind-a-result).
- Run `project_lineage` from the command line with
  `artisan inspect run project_lineage`.
- `list_runs` returns each run's `run_name`.
- MCP output schemas no longer carry generated titles, which makes the tool
  definitions smaller.
- Call a creator or composite in the current process with `run_operation`.
  Use `Executor` for a scoped scratch directory across calls. See
  [direct operation calls](docs/how-to-guides/writing-creator-operations.md#call-operation-directly).
- Select creator or static `CompositeDefinition` calls at preparation and
  submission with `CalledOperation`, including optional `runner_resources`
  overrides for isolated or remote callees. The containing step captures the
  selection and publishes its own outputs. See
  [configured calls](docs/how-to-guides/writing-creator-operations.md#select-calls-through-run-configuration).
- Invoke declared called operations from command tools and foreign environments
  over parent-worker Unix-socket callback IPC (`ARTISAN_CALLBACK_*`), backed by
  supervised isolated local child workers (`_isolated_callback_worker`) and
  remote Modal `CallbackWorker` deployments, with depth-1 callback nesting
  enforced.
- Filter on scores from another run by passing their output as the optional
  `metrics` input of `Filter`. See
  [which metrics are used](docs/how-to-guides/writing-curator-operations.md#choose-which-metrics-are-used).
- Choose where runners store prepared software with `ARTISAN_CACHE_ROOT`. See
  [where prepared software is stored](docs/how-to-guides/execute-environments.md#know-where-prepared-software-is-stored).
- `prepare` removes prepared environments that nothing has used for 14 days. Run
  `artisan env prune` to do the same yourself or with other settings. See
  [removing unused environments](docs/how-to-guides/execute-environments.md#remove-unused-environments).
- Core `ArrayArtifact`, `ArrayAxis`, `resolve_array_references`, and
  `inspect_arrays()` for typed dense and sparse array outputs and local
  reference resolution.
- Application operation discovery via `__artisan_operations__` and unified
  repeatable `--load-module` flags (merged with `ARTISAN_LOAD_MODULES`) across
  `artisan op`, `artisan inspect`, and `artisan-mcp`.
- `CompositeDefinition.independent_input_streams` and `shared_input_roles` for
  matching creator input stream policies on composites.
- Canonical Modal GPU type validation (`CANONICAL_MODAL_GPU_TYPES`) failing fast
  before remote work on non-canonical aliases, auto-upgrade specifiers, or
  unknown SKUs, plus separated `GPUCompatibilityProfile`, `ObservedGPUHost`,
  and `ExecutionResourcesObservation` telemetry.
- `ModalRunner.environment_name` and `ModalVolumeBinding.environment_name` for
  targeting explicit Modal environments.
- `test-large-deposit`, `test-modal`, and `test-modal-seq` Pixi tasks, plus the
  `scripts/check_repo_hygiene.py` pre-commit hook.
- Cancel one dispatched unit by its exact attempt with
  `PipelineManager.cancel_unit()`. Other units can finish and publish their
  results. See [targeted cancellation](docs/concepts/execution-flow.md#cancel-one-dispatched-unit).
- Define fixed finalized artifacts in `InputSpec.default`. Omitted roles use
  those artifacts, while explicit inputs replace them. Creators can declare
  inputs shared across batches and optional parent roles on individual results.
  See [creator input and lineage contracts](docs/how-to-guides/writing-creator-operations.md#declare-inputs-and-outputs).
- Use prepared read-only access to external artifact files. A descriptor records
  file identity, and the runner binds an existing verified installation. See
  [external artifact access](docs/how-to-guides/external-artifact-access.md).
- Export a portable read-only copy of an Artisan store with explicit
  redaction of supported operational fields. See
  [publication exports](docs/how-to-guides/exporting-publication-stores.md).
- Query direct retained provenance edges, including parents without an origin
  step. See [provenance queries](docs/how-to-guides/inspecting-provenance.md).

### Changed

- **Editing a local package's README no longer invalidates prepared environments or cached results.**
  `project.readme` is materialized as an empty file when building local wheels, so
  README edits leave `EnvironmentSource.digest` unchanged unless the README is also
  packaged into the wheel (`packages`, `only-include`, `force-include`, or
  `license-files`) or listed in `[tool.dexterity-artisan.environment] assets`.
  This changes the software digest once for every environment whose local packages
  declare `project.readme`: earlier cached results miss and Modal deployments must
  be updated. The Artisan store format is unchanged.
- **Store format version 4.** `_artisan/store.json` now uses `"version":4`. Step
  admissions record the step's `failure_policy`, assignment cancellation decisions
  record `cancel_reason`, `cancel_kind`, and `failed_delivery_id`, and step-level
  infrastructure failures persist under `_artisan/step-errors/` so crash recovery
  reconstructs the same step outcome and failure details. Start a new store root
  rather than editing `_artisan/store.json`.
- **`PipelineManager.resume()` and `artisan store abandon-step` adopt verified
  sealed results after a controller crash.** When the controller dies after
  workers seal results in `staging_root` and before those results are committed,
  `resume()` verifies and commits valid seals (including referenced stored inputs
  and duplicate-seal detection) when this process holds the OS writer lock and the
  step was not cancelled. If every unit settles, `resume()` publishes the step
  with its recorded failure policy and closes strictly queued downstream `pending`
  steps as `skipped` (`skip_reason="controller_interrupted"`). If any unit still
  lacks a seal, `resume()` keeps the seals it already adopted and raises
  `PersistenceIntegrityError` naming the step, unsettled units, and
  `artisan store abandon-step --confirm-terminated`. `abandon-step` also adopts
  valid seals before fencing missing or invalid units (unless `--take-over` is set
  or OS file locks are unsupported), publishes cleanly without
  `abandoned_by_operator` when every unit settles without abandonment fences, and
  adds `adopted_units` and `refused_seals` to `AbandonStepResult`.
  `artisan store repair` still never chooses a new winner. See
  [Crash recovery](docs/concepts/storage-and-delta-lake.md#storage-crash-recovery).
- **A step is reused when it receives equal content, whichever step produced it.**
  Before, a step ran again whenever an earlier step had run again, even with the same
  output. The settings, the software, and the content, names, roles and order of the
  inputs must still match. Input artifacts no longer have an `origin_step_number`
  inside an operation, and names and content must not depend on
  `PostprocessInput.step_number`. See
  [bypass caching and resume](docs/how-to-guides/configuring-execution.md#bypass-caching-and-resume).
- **Lineage and associated artifacts follow the current run through reused steps.**
  `LINEAGE` pairing, the `ZIP` check, and `with_associated` give the same answers as
  with `skip_cache=True`. In creators and curators, `with_associated` no longer finds
  an artifact that only an earlier run derived from the same reused input. The current
  run must run the step that derives it, which reuses its result.
- **Every curator runs as one unit, recorded like a creator's.** `cancel_unit`,
  `metadata["cache_reuse"]`, failure reports, timings, command records, and replay work
  the same for both. A curator that reads only its inputs, such as `Merge`, is reused
  when it receives equal content. One that reads more of the store, such as `Filter`,
  runs every time, and `searched_store` counts it in `cache_reuse`. A step after it is
  reused when the same artifacts pass. A step fails when a file of one of its inputs
  changed, and is refused when its parameters contain a credential. A
  `PassthroughResult` may name only inputs of the step. The `FileRefArtifact` that
  `convert_file` receives has no `origin_step_number`. `Filter` after a step with many
  units is much faster. See
  [when a curator is reused](docs/how-to-guides/writing-curator-operations.md#when-a-curator-is-reused).
- **Curator outputs keep the order and the repeats of what the curator returns.** Before,
  each artifact was in an output once, sorted by ID. An artifact that is in two merged
  streams is now in the output of `Merge` twice, so a later step processes it twice.
  `ZIP` pairs merged and filtered streams by position when the order is right, and
  `LINEAGE` pairs filtered items also with results that other steps derived from the
  same items. If a config refers to an artifact that the store cannot identify, the
  creator that takes the config fails, not `Merge`. See
  [merging branches](docs/how-to-guides/building-a-pipeline.md#merging-branches).
- **`with_associated` finds the children that `DeclareLineage` declared** wherever the
  same parents are used. Before, it found them only for parents that a curator had
  passed on.
- **A curator writes files into a directory of its own.** `artifact_store.files_root`
  is an empty directory for one run of the step, and Artisan keeps the files that the
  result names. Two runs that wrote the same path used to replace each other's file.
  `ConsolidateAppendables` now also writes each record once when the store already
  knows it in several files.
- **Units that finish together are committed together.** A step with many small units
  finishes sooner and writes far fewer files: 100 one-artifact units make 69 Delta
  commits instead of 906. Each unit is still checked, selected, and recovered on its
  own. Progress shows a unit as accepted when its group is complete, so the count can
  rise by up to 16 at once. Stored results do not change. See
  [commit ordering](docs/concepts/storage-and-delta-lake.md#commit-ordering).
- **A store has one writing process at a time.** Two processes that wrote to one
  store could leave a duplicate row that `repair` cannot fix. Creating or resuming a
  pipeline, replay, `artisan store repair --apply`, and `abandon-step` now fail with
  `StoreInUseError` while another process writes, and name its run, process, host, and
  start time. `finalize()`, `close()`, the end of a `with` block, or the end of the
  process frees the store. Reading is unaffected, and pipelines in one process can
  still share a store. `abandon-step --take-over` ignores the lock of a controller that
  can never continue. See
  [a store that another process is writing](docs/how-to-guides/configuring-execution.md#a-store-that-another-process-is-writing).
- **Accepting and reading a result takes less memory.** The orchestrator checks,
  commits, and reads back one artifact at a time, so memory depends on the largest
  artifact and the number of artifacts, not on the size of the result. Every check
  still runs. Custom reference policies can find an artifact with
  `ReferenceContext.referent`. See
  [memory and local scratch space](docs/concepts/storage-and-delta-lake.md#memory-and-local-scratch-space).
- **A step with empty inputs no longer stops the rest of the run.** Only steps
  that need its outputs are skipped; other branches run. `ZIP` pairing with one
  empty input now skips the step instead of failing it. `StepResult.output(role)`
  works on a skipped result and refers to no artifacts. Each entry in the `steps`
  list from `finalize()` has a `skip_reason`. The `pipeline_stopped` reason is
  gone. See [empty inputs](docs/concepts/error-handling.md#empty-inputs-skip-a-step).
- **`ZIP` fails instead of pairing the wrong items.** A step or `DeclareLineage`
  that pairs by position now fails when recorded ancestry shows that two items of
  different pairs belong together, for example after two merges listed their streams in
  a different order. The error names the items and says how to pair them. An intended order
  that it refuses, such as a negative control, can be passed as registered artifact
  IDs. See
  [misplaced pairs](docs/how-to-guides/building-a-pipeline.md#fix-misplaced-pairs).
- **`DeclareLineage` records its pairs in every run.** Before, a rerun in the same
  store dropped the pairs that an earlier run had declared. `LINEAGE` then lost
  those pairs, and `ZIP` could join the wrong items.
- `get_associated`, `load_edges_df`, the direct ancestor and descendant queries, and
  the artifact graph show a relation once when several executions recorded it.
- `LINEAGE` and `NAME` pairing fail when nonempty inputs have no matches. Before,
  the step was skipped and the run could still report success.
- Rename `execute_as_tool` to `run_function_as_command` in operation classes.
  Upgrade Artisan in both the worker and the command environment.
- The Modal runner now ships with Artisan. Install `dexterity-artisan[modal]`
  and import `ModalRunner` from `artisan.modal`. Update the controller and
  prepare a matching worker deployment before running remote steps. See
  [Run Remote Workers](docs/how-to-guides/running-remote-workers.md).
- Prepared local environments that lock the same dependencies now share one
  installation, and local packages are installed in a separate layer. A code change
  no longer reinstalls dependencies. Call `prepare` again after upgrading, also for
  Apptainer images. Existing results stay reusable, because software identities are
  unchanged. A provider that builds paths from `target.prefix` must call `native_executable` instead.
- Runner providers can list variables that say where a unit runs, such as a job ID, in
  `public_runtime_env` on a dispatch or in `launch_inert_calls`. Their values stay
  readable in errors, logs, and command records, and replay does not ask for them. Every
  other `runtime_env` value is still redacted. A name that looks like a credential raises
  unless its value is a flag or a number. An implementation of
  `PreparedAssignmentSoftware.create_adapter` must accept `public_runtime_env`.
- Failure reports now include every failed step and its reason, also when a step
  failed before its units ran or a worker crashed. `inspect_failures`,
  `artisan failures` and `diagnose_run` have a `scope` column (`execution`, `unit`
  or `step`) and a `units` column. `unit` and `step` rows have no
  `execution_run_id`, so filter on `scope` before using it. `inspect_pipeline` has
  a short `error` column. See
  [failures](docs/how-to-guides/inspecting-provenance.md#diagnose-failures-and-timing).
- When a local worker process dies, only the unit it was running fails. Finished units
  keep their results, units that had not started run in a new worker, and the step ends
  as `partial`. Three crashes in a row with no successful unit between them fail the
  step. The unit's error gives the signal or exit code and the last lines of the
  worker's error output. See
  [when a local worker dies](docs/concepts/error-handling.md#when-a-local-worker-dies).
- **Breaking: `time_limit` works for local runs and has no default.** `LocalRunner`
  used to ignore it. It now fails a creator unit that runs longer than the limit its
  operation or step declares. `RunnerResources().time_limit` is `None` instead of
  `"01:00:00"`: local units then have no limit, and Modal still allows one hour. A
  runner provider must accept `None`. See
  [limiting how long a unit runs](docs/how-to-guides/configuring-execution.md#limit-how-long-a-unit-runs).
- **Breaking: `Filter` fails instead of guessing.** The step fails when no metric
  has a criterion's field or belongs to an artifact being filtered, when a named
  step does not exist, when one artifact has different values for a field, and when
  an artifact ID does not tell which metrics belong together. These cases used to
  select nothing or one of the values. See
  [missing and conflicting values](docs/how-to-guides/writing-curator-operations.md#missing-and-conflicting-values).
- When several current steps share a name, pipeline wiring, named artifact
  inspection, failure logs and metric requests select the highest step number
  in the run. A pending or failed attempt at that position still takes
  precedence. Use an explicit position or attempt ID to select another step
  in interfaces that accept those selectors.
- **Breaking: consistent execution names.** Pipeline `run` and `submit` use
  `definition=` for either an operation or composite; positional calls remain
  valid. `artisan.execution.Executor` replaces `ExecutionSession`, and
  `RuntimeEnvironment` is removed. Retired names have no aliases. Execution
  behavior and the Artisan store format are unchanged.
- Prepared environments are reusable across operations and pipelines. Each
  submission resolves shared environments once; repeated preparation reuses
  completed installations and compatible Modal deployments. Normal execution
  trusts the prepared installation and checks availability and runtime metadata
  without hashing installed packages or entire Apptainer images. Change declared
  inputs and prepare again instead of editing installed files. Old preparation
  records require explicit preparation with matched core/provider versions;
  this does not change the Artisan store format.
- **Breaking: independent software and worker placement.** Command operations
  declare `environment = Environment.from_pixi(...)`. Configured runners prepare
  worker and tool software explicitly, then execute without installing or
  deploying. Local, Modal, and Slurm place the complete Python lifecycle;
  commands use their prepared Pixi, OCI, or Apptainer environment. Execute-only
  endpoints and the former environment selectors and receipts are removed. See
  [execute environments](docs/how-to-guides/execute-environments.md).
- **Breaking: composites are one persistence boundary.** `compose(ctx)` declares
  creator calls with `ctx.call` and selects exports with `ctx.output`. Children
  share one worker per unit and do not create separate persisted steps or cache
  checkpoints. `Executor.run` invokes the same lifecycle without pipeline
  persistence. Output occurrences preserve order, repetition, and exact producer
  attribution even when content deduplicates. See
  [composition](docs/concepts/composites-and-composition.md).
- **Breaking: Artisan store format v3.** Stores use
  `{"format":"artisan.store","version":3}`. Acceptance and recovery require the
  recorded owner and complete verified result. Version 3 tables keep their complete
  transaction log. Stores from earlier development versions, which could stop
  opening 30 days after a curator step, are rejected. Incompatible or unlabeled store
  roots reject with `IncompatibleStoreError` without mutation; use fresh Delta
  and staging roots instead of editing `_artisan/store.json`. The tables
  `orchestration/executions`, `orchestration/cache_reuse`, `provenance/artifact_edges`,
  and `provenance/execution_edges` are gone. Use `artisan inspect`,
  `artisan.visualization`, or `ArtifactStore.provenance` for what they held.
  Publication exports
  are portable read-only inspection bundles without writer or replay authority.
- Persistent cache reuse requires explicitly prepared, qualified worker software.
  The default `LocalRunner()` can execute in the current Python installation but
  does not claim a locked dependency closure. Replay requires an explicitly
  imported root definition and preserves the outer operation or composite boundary.
- Pipeline output references select the exact source attempt. Accepted input
  occurrences, associated artifacts, and configuration referents are captured
  before cache lookup and delivered to the worker without another lookup.

- Package versions now use the static `[project].version` in `pyproject.toml`,
  starting at `0.2.0.dev0`, and stay unchanged across development commits and
  worktrees. `artisan.__version__` reports the installed distribution version.
  **Breaking:** `artisan.__version_tuple__` is removed; use `artisan.__version__`.
  Release publication checks both built distribution versions against the tag.
- Development environments now require Pixi 0.83.0. Comments and task-only
  manifest edits no longer require lockfile refreshes. Existing source checkouts
  should follow the [upgrade instructions](docs/getting-started/installation.md#before-upgrading).
- **Breaking: explicit CSV artifact contract.** Replace
  `DataArtifact`, `IngestData`, and `inspect_data` with `CSVArtifact`, `IngestCSV`,
  and `inspect_csv`. The registered type and built-in ingestion output role are
  now `csv`; CSV content lives in `artifacts/csvs`. The old names have no aliases.
  Keep earlier stores with their matching Artisan version to inspect or export
  their contents before re-ingesting into a new store. CSV parsing is unchanged.
- `IngestFiles` now returns an explicit `ArtifactStreamResult`, and `IngestCSV`
  converts and stages files incrementally within one execution. A failed import
  exposes no converted prefix. Each individual CSV must still fit in memory.
  Custom ingesters should advance their operation versions when adopting the
  stream contract; the built-in CSV ingester now uses version 2.
- **Breaking: local-only pipeline storage and store-blind creator workers.**
  Pipeline stores require local filesystems (`require_local_storage()`). Creator
  workers no longer read or write the pipeline store directly, and Modal
  replaces multi-unit worker packs with single-unit ephemeral v2 volume
  transport (`unit_owner.py`).
- Pre-deployed Modal `Cls` workers (`AssignmentWorker`, `CallbackWorker`) with
  fixed `app_name`, deterministic three-layer container images, and call-time
  resource and volume binding via `Cls.with_options()`.
- Sliced Pixi environment hashing and resource-decoupled
  `ModalSoftware.software_digest`: changing CPU, memory, timeout, volumes, or
  app name preserves cache hits, and mandatory resolve-time GPU probes are
  retired in favor of observed execution resources
  (`ExecutionResourcesObservation`).
- Unselected local wheels in multi-environment Pixi manifests are materialized
  as 0-byte `.whl` placeholders in `EnvironmentSource`.
- Incremental storage commit proofs, version-keyed Delta snapshot caching,
  static native Pixi environment activation capture, and reduced package
  discovery and worker bootstrap scans.
- Unversioned prepared-environment cache directories (`deps`, `targets`, `oci`,
  `sif-images`, `modal/images`, `/opt/artisan/environments`) and `projection_version` reset
  to `"1"` after removing pre-release version counters and compatibility shims.
- Delta deposits, verification, and recovery process payloads in bounded batches
  using private local scratch files. Historical content is read only for relevant
  keys; all files for one table effect still enter Delta in one transaction.
  The orchestrator needs local scratch space.
  PyArrow 26 and delta-rs 1.4 are the minimum supported versions for this path.
- An existing store accepts new artifact types: the next pipeline or step creates
  their tables. A process that has not loaded a type can still list runs, trace
  lineage, read other types and add results; only that type's artifacts, `resume`
  of a run that wrote them, and `repair` ask for its module. See
  [creating artifact types](docs/how-to-guides/creating-artifact-types.md#load-the-type-in-every-process).
- Steps with many small artifacts, cached reruns, curators such as `Merge` after many
  units, and `list_runs` finish much sooner. Artisan checks each producer and reads each
  stored file once per operation instead of once per input. Accepted results pass the
  same integrity checks as before.
- The units of a step are admitted together. A step that fails while it is still
  publishing unit inputs leaves no admitted units.

### Fixed

- A creator step that is cancelled before its units are admitted now stores a reason, so
  `inspect_failures` and `artisan failures` list it.
- An environment variable such as `TOKENIZERS_PARALLELISM=false` or `MAX_TOKENS=8` no
  longer makes creator steps fail or removes text from logs. A variable is treated as a
  credential when its name looks like one and its value has at least eight characters and
  is not a number or a flag word. Parameters named `tokenizer` or `secretion_signal`
  are accepted.
- When a step is refused because a setting contains a credential, the error names the
  setting and any matching environment variable without showing the value. A credential
  in a configured call is refused in the same way, whether it is a fixed setting or a
  default, example or allowed value of a parameter. See
  [supplying credentials](docs/how-to-guides/debugging-executions.md#supply-credentials-safely).
- A run stopped while committing results can be repaired, abandoned, and resumed
  after another run has produced the same artifacts. Before a repair, curators and
  inspection helpers in the other run no longer fail on those artifacts.
- A store can be exported after a step was cancelled, failed or abandoned while its
  units were being admitted.
- When the store records a step's units but reports an error, the failed step cancels
  those units.
- A curator that reads damaged content from the store fails instead of using it.
  `ArtifactStore.load_metrics_df` checks each metric against its ID, and
  `load_original_names` checks the names that a curator reads beyond its inputs. An
  artifact that the store lists but whose content is missing is now an error in
  `get_artifact`, `get_artifacts_by_type`, `get_associated` and both of these.
- A step that accepts a very large result no longer fails with
  `Assignment cleanup could not be confirmed` when the pipeline process is too busy to
  notice in time that its workers have ended.
- `Filter` selects only on metrics from its own run. A store that held the same
  artifacts from several runs could select on another run's scores without an error.
  Step names and numbers now refer to steps of the current run, also when a
  score was reused from cache.
- `Filter` matches metrics through the steps that led to them. When two steps made
  equal artifacts from different parents, a metric could count for the wrong parent.
- `Filter` diagnostics tell in `uses_ancestor_metrics` whether a criterion used the
  metrics of the artifacts' ancestors.
- `Filter` reads each metric separately. A decimal after many whole numbers is no
  longer cut, and NaN counts as a missing value.
- Runner providers that use `launch_inert_calls` can read the log, tool output, and
  command records of a failed creator unit from its handle's
  `delivery_diagnostics()`. Use `matching_failure_diagnostics` to pass them on in a
  failed reply.
- A curator that fails before it can record its execution returns its setup
  error to the caller. A curator that reports a staged execution still has
  its stored result verified.
- Modal preemption and transport resilience: transient `FunctionCall.get()`
  poll errors retry with bounded exponential backoff (`_polling.py`), warm
  containers handle `InputCancellation` cleanup with forced-cancel escalation
  and `UNKNOWN` ownership reporting when cleanup is unconfirmed, callback output
  uploads over the single-unit ephemeral transfer volume (`unit_owner.py`) are
  preemption-safe, and `AssignmentInfrastructureError` is isolated under
  `FailurePolicy.CONTINUE` so healthy active siblings drain and commit while
  the step still reports `FAILED`.
- Capture command `stderr` and `stdout` chronologically in `tool_output.log`.
- Inherit parent `ContextVars` in the `CallbackServer` worker thread so remote
  callback dispatchers see worker-bound scopes.
- Handle null origin steps when sorting nodes in micro provenance graphs.
- Filesystem errors during creator staging cleanup after a verified commit log
  a warning. The accepted result remains available.
- Publication export rejects invalid redaction input before reading source run
  history.
- Failed application imports discard the operation, composite, and artifact type
  registrations made during discovery. Strict startup rejects overlapping imports
  with pending registrations and can be retried after the import finishes.
- `StreamingEcho` uses its configured shell. Its default remains Bash, and
  the operation version is now 3.
- Filter criteria detect ambiguous metric fields even when their names start
  with an underscore. Step-qualified criteria select metrics by their recorded
  origin step number.
- The evidence export command uses the supplied files root and storage options
  when opening the source store.
- File reference materialization restores the recorded original filename,
  including its extension, inside the artifact's own directory.
- Native Pixi preparation honors an explicitly supplied `PIXI_OFFLINE` setting.
- Prepared worker runtime checks respect Python metadata search order and
  verify wheel-installed scripts against their canonical interpreter paths.
- `PipelineTimings.execution_timings()`, `execution_stats()`, and
  `plot_execution_stats()` show the phases of every step. Before, they had none for
  creator steps, which `artisan inspect` could already show. A step that lacks a phase
  of another step, as a curator does, still gets its bar in the plot.

### Removed

- **Breaking: removed S3 and object-store pipeline storage support**, including
  the `s3` and `gcs` package extras, `s3fs` and `botocore` dependencies, and
  S3/MinIO test suites and documentation.
- Removed pre-release version counters, compatibility shims, and versioned
  prepared-environment cache directories.
- **Breaking for runner providers:** removed `prepare_curator`, `resolve_curator`, and
  `launch_curator`, and the types that `artisan.orchestration.runner_api` exported for
  them: `AdmittedCurator`, `CuratorAdmissionReference`, `CuratorHandle`,
  `CuratorLaunchError`, `CuratorReply`, `CuratorReplyContext`,
  `PreparedCuratorSoftware`, `StagingResult`, `capture_curator_definition`, and
  `execute_admitted_curator`. `resolve` and `launch` get a curator's unit like any other.
  A runner whose workers can read the store declares `supports_curators = True`.
  `PipelineDispatch` replaces `CuratorDispatch`.
- Removed the `configuration_replacements` argument of `replay_execution` and
  `artisan execution replay --supply`, because no parameter can hold a credential.
- Removed the top-level `recording` field of command records. Each command is under the
  entry in `invocations` that ran it. Publication exports made by earlier development
  versions cannot be opened.
- Removed `group_id` from `ArtifactProvenanceEdge`, `load_edges_df`, and
  `load_direct_edges_df`. It was always empty for the results of creators.
- Removed the `ArtifactStore` methods `prepare_artifact_index_entry`,
  `prepare_artifact_location_entry`, and `validate_staged_artifacts`.
  The staging and acceptance paths construct and validate these records.
- Removed `AnchoredNameGrouping`. For exact-name input pairing, see
  [name-based pairing](docs/tutorials/02-pipeline-design/05-name-based-pairing.ipynb).
- Removed the notebook `InteractiveFilter` and its selection operation. For new
  selections, see the [Metrics and Filtering tutorial](docs/tutorials/02-pipeline-design/03-metrics-and-filtering.ipynb).
  Existing selections in an Artisan store remain readable through ordinary
  inspection. Replay of an old selection requires a matching Artisan revision
  that includes its operation definition.

## Earlier 0.2.0 development changes

These entries describe intermediate operation, runner, and storage contracts.
For the current upgrade path, see the unreleased changes above and the
[installation guide](docs/getting-started/installation.md#before-upgrading).

### Added

- Trusted application loading through `application_modules`, shared by pipelines,
  workers, inspection, store repair, and replay. Missing registrations and name
  collisions fail before execution or repair writes.
- Typed configuration dependencies through `InputSpec.resolve_references=True`
  and `inputs.referenced_artifacts(config)`. Referenced artifacts remain
  available through creator phases and replay. Remote execution still requires
  the operation to prepare portable input files and declare output lineage.
- Managed command ownership on Linux and macOS. An independent supervisor tracks
  launched command groups and performs bounded graceful-then-forced cleanup when
  cancellation, worker loss, or a timeout interrupts them. Built-in Docker
  execution through a local Unix daemon endpoint registers the exact container
  before starting it and verifies its removal.
  Unproven cleanup remains `unknown`; unrelated or deliberately detached
  processes are outside the guarantee.
- Structured command evidence for command executions, including actual
  wrapped argument lists, execution order, outcomes, redaction, and subprocess
  launch timing. Commands can be inspected without parsing tool output.
- Single-execution debug replay with fresh attempt identities, verbose output,
  preserved diagnostics, and explicit limits when reconstruction is unavailable.
- Per-step and composite `cache_policy` overrides with documented inheritance.
- `PerArtifact` preprocessing results for independent execute calls within a
  worker batch.
- `GroupByStrategy.NAME` for exact-stem input pairing and per-step `group_by`
  overrides.
- `DeclareLineage` for explicitly recording relationships between existing
  artifacts.
- `StorageConfig` for local filesystem store roots and explicit Delta client
  options.
- Run-scoped through-N ingestion and an artifact-writing skill.
- Optional read-only `artisan-mcp` server for operation discovery, run status,
  artifact queries, provenance, and failure diagnosis. Includes setup guidance
  and stdio-client checks for development and installed release packages.
- Exact metric observation, outcome assessment and run-comparison readers, also
  exposed through read-only MCP tools. Criteria and correspondence are explicit;
  reports retain missing evidence, population coverage and numeric precision.
- Local inspection through `artisan.inspection` and `artisan inspect`, with
  discoverable request/response schemas and shared validation, bounded responses
  and pagination across Python, CLI and optional MCP. Local interfaces work
  with the base Artisan installation.
- Installed operating guidance through `artisan guide`, with package version,
  source and content digest. The portable `pipeline-operate` skill prefers local
  interfaces, checks installed contracts and preserves explicit remote targets.
- Complete assessment and comparison exports through Python and
  `artisan evidence export`. Saved reports include their schemas and completion
  manifests; `load_evidence_export` verifies them without reopening the source
  store. Missing source evidence remains explicit in the saved report.
- Staging recovery before cache lookup, with independent `recover_staging` and
  `preserve_staging` controls. Finished executions from interrupted or cancelled
  steps can be reused without changing the source step's history.
- Explicit repair reports and recovery of interrupted logical commits and
  unplanned finished executions, with optional staging preservation.
- Exact execution-linked provider-log inspection through `inspect_worker_log()`.
- Native Linux/macOS command tests, Docker cancellation checks, and an isolated
  live Modal qualification procedure.

### Changed

- Full, integration, and sequential test tasks now require Docker checks to run.
  Shared setup prepares and caches the pinned test image, fails early when
  Docker is unavailable, and supports focused checks through `test-docker`.
- **Breaking: MCP inspection responses.** Tools advertise typed success/error
  schemas and signal query failures with native MCP errors. Detail collections
  use bounded pages and opaque cursors tied to the query and projected evidence;
  step results are flat artifact-reference pages. Metadata requires explicit
  selection. Clients must restart changed views and handle error results rather
  than treating error envelopes as successful data. Continuations use
  `follow_up.capability` instead of `follow_up.tool`. Handled Artisan query
  failures retain structured details, while requests rejected by MCP schema
  validation can return text-only protocol errors. See
  [MCP migration and limits](docs/how-to-guides/connecting-mcp.md).
- Require FastMCP 3.4.0 or newer. Blocking inspection runs in workers so other
  requests remain responsive; disconnecting a client does not cancel a pipeline.
- **Breaking: post-step operations.** The `post_step` argument and
  `PostStepFuture` are removed. Submit the follow-up curator as an explicit step
  wired to the preceding outputs.
- **Breaking: explicit lineage is required.** Replace `infer_lineage_from` with
  `derives_from` and return a lineage entry for every emitted artifact role.
  `LineageMapping` uses `draft_index` and `source_output_index` instead of
  output names; input parents still use `source_artifact_id`. The optional
  `ArtifactResult.add_artifact(..., sources=...)` constructs the same mappings.
  Automatic filename, dispatch, and config-content lineage inference is removed.
  Config-producing operations explicitly preserve their referenced parents.
  Operations may call the public
  `artisan.operations.lineage` matcher themselves. Joint parent groups contain
  only declared parents. Downstream operations must migrate with this release;
  no compatibility interfaces remain.
- Require Polars 1.30.0 or newer for execution-seal Parquet metadata.
- Package metadata declares runtime dependencies and optional `modal` and `mcp`
  extras.
- Ordinary reads use completion records for visibility and retain artifact checks
  on access. Historical effect verification is an explicit read-only store repair
  inspection; startup recovery validates only the work it must recover or clean.
- **Breaking: complete-file artifacts.** Use `FileRefArtifact` (`file_ref`,
  locator `path`) for existing inputs and generated files of any size.
  `LargeFileArtifact`, `large_file`, and their module are removed without
  compatibility aliases. The example producer is now `FileGenerator`
  (`file_generator`) in `artisan.operations.examples.file_generator`;
  `LargeFileGenerator` and its module are removed. Generated outputs can feed
  directly into `IngestFiles` consumers. FileRef materialization now writes
  `directory/artifact_id/basename(path)` to prevent same-name collisions;
  callers must use the returned path. Unfinalized drafts cannot be materialized.
- **Breaking: store schema and identity overhaul.** Stores use typed artifact
  identity, independent artifact locations, current-run cache-reuse relations,
  completion-gated logical commits, inventoried immutable execution seals,
  batched recovery commits, canonical command/replay evidence, and exclusively
  operation-declared artifact lineage. Complete files share `artifacts/file_refs`;
  the former `artifacts/large_files` table is no longer registered.
  Existing stores must use a new Delta root; there is no migration or
  compatibility reader.
- **Breaking: public imports and operation parameters.** Use the documented
  package facades; the root package no longer re-exports implementation types.
  Operations declare a nested `Params` model and its `params` field. Flat
  operation parameters and retired compatibility APIs have been removed.
  Artifact lineage queries use `store.provenance` instead of forwarding
  methods on `ArtifactStore`.
- **Breaking: creator methods and execution settings.** Replace `execute()` with
  `execute_function()` for Python creators, or implement `execute_command()` for
  command creators. Replace `backend` with `step_runner` and `Backend` with
  `Runner`; the pipeline default is `default_step_runner`. Replace `execution`
  and `ExecutionConfig` with `batch_strategy` and `BatchStrategy`. Replace
  `resources` and `ResourceConfig` with `runner_resources` and `RunnerResources`
  for worker placement.
- **Breaking: per-artifact preparation.** Wrap values in `PerArtifact(...)`
  when each input needs its own execute call. Plain lists are shared values,
  not a request for per-artifact slicing.
- **Breaking: managed command completion.** Commands and their registered
  children must finish before `run_command` succeeds. Background services and
  nested native pipelines or replay inside managed work are unsupported.
- **Breaking: orchestration and runner contracts.** Native local execution
  replaces Prefect. SLURM runners come from `artisan-submitit`; pass a configured
  provider instance and use `artisan.orchestration.runner_api` for provider
  implementations. Routers settle one ordered `UnitResult` per submitted unit
  and attach worker logs there. Resuming an external-runner pipeline requires
  its configured provider instance.
- **Breaking: compute ownership.** The unused pipeline-wide
  `default_compute_provider` setting is removed. Operations declare
  `environment` and `runner_resources`, and steps can override runner resources
  explicitly.
- **Breaking: ingest selection.** `IngestPipelineStep` requires a source run and
  selects that run's accepted outputs. Through-N mode unions outputs through
  the inclusive boundary. Ingest reads the source again on every invocation;
  operations can declare when their inputs/configuration are insufficient for
  safe cache reuse.
- **Breaking: log layout.** Pipeline sessions and failure logs have sortable,
  unique paths. Readers use the same canonical layout as writers; old paths
  have no fallback.
- Mapping and typed configuration overrides share one validated recursive patch
  contract. Explicit defaults and null values retain their meaning, and hashing
  uses the same prepared configuration that execution consumes.
- Artifact identity separates types and semantic content from storage locations.
  Ordered input occurrences enter cache identities; loading external artifacts
  verifies their bytes before use.
- Step history uses explicit terminal states, guarded transitions, partial
  outcomes, and confirmed/rejected/indeterminate cancellation evidence. Cache
  hits have their own current-run attempt and preserve source execution links.
- Replay preserves explicitly declared public command and environment settings.
  Protected values must be supplied again; fresh replay snapshots apply the same
  redaction rules as ordinary execution.
- Durable configuration, command evidence, and diagnostics redact recognized
  credential fields and known secret values while preserving authored metadata.
  This does not inspect arbitrary artifact content, raw command-output files,
  or provider logs, and it does not rewrite historical stores.
  Use a fresh Delta root to keep old sensitive rows out of new run history.
- Worker identity is resolved once into an immutable worker runtime.
- Setup, contributor hooks, and notebook-kernel registration are explicit tasks.
- Authoring skills use noun-first names: `operation-write`, `composite-write`,
  `pipeline-write`, and `artifact-write`; old skill names have no aliases.
- Tutorial paths follow the numbered learning sequence and published examples
  use the supported API.

### Fixed

- CLI operation and store commands route Python and native diagnostics to stderr,
  preserving machine-readable JSON and bare image references on stdout.
- Execution-cache misses use one committed execution scan; later failed runs do
  not hide earlier reusable successes.
- MCP store-reading tools, resources and prompts stop when configured
  application definitions fail to load. Discovery remains available to inspect
  registration errors.
- Current result readers no longer fall back to an older successful attempt when
  the selected attempt failed or was cancelled. Explicit historical selection
  remains available.
- Ingest and recovery preserve committed curator results, dynamic output roles,
  artifact types, and result metadata.
- Local Docker commands honor the supplied execution directory instead of the
  image's default working directory.
- Modal cancellation distinguishes an accepted request from proven termination.
  An accepted request returns `unknown`; the client does not poll for physical
  termination. Cancelled calls cannot publish downloaded outputs as successful
  results.
- Native cancellation retains completed work and confirmed cleanup evidence
  across worker-exit races, later supervisor loss, and refused redundant signals.
- Cancellation arriving as native cleanup completes preserves confirmed closure
  instead of reporting a failed step when the supervisor has already exited.
- Public replay configuration no longer overwrites secrets supplied for the new
  attempt.
- Strict store validation accepts registered artifact schemas containing
  `Float32` and nested `List` columns, matching their existing Delta representation.
- Recovery batches finished executions from each source step through the ordinary
  commit writer. Completed work is skipped when no staging cleanup is needed;
  recovery no longer repeatedly verifies historical table effects.
- Cancellation retains uncommitted staging regardless of the preservation flag.
  Cleanup removes only verified committed files and retains changed or unlisted
  evidence. Provider-log delivery no longer mutates sealed worker results.
- Directed-ancestry lineage pairing no longer accepts sibling-only matches and
  fails clearly on ambiguous equal-distance candidates.
- Cancellation and provider/bootstrap failures settle affected units without
  discarding completed results or hiding execution failures.
- Pipeline logs remain isolated across managers and release their file handlers
  on finalization. Timing distinguishes subprocess creation from tool runtime.
- Streaming subprocesses close their output pipes on completion and interruption.
  Failure and cancellation diagnostics redact known credential values.
- CLI model results preserve JSON arrays and values instead of Python object
  representations.
- Run-scoped inspection, provenance, and MCP readers preserve cached membership
  and reject incomplete or inconsistent committed storage evidence.
- Identical artifacts produced or imported at later steps deduplicate while
  retaining their first committed origin.
- Loaded artifact payloads count as hydrated without optional origin metadata;
  decoded values cannot mutate finalized content under an existing identity.
- Filters preserve each criterion's selected metric source.
- Staged artifact effects deduplicate by their natural identities.
- Optional dependencies load lazily, MCP surfaces are bounded, and packaged
  examples and documentation reflect the current release contracts.

## [0.1.2a5] - 2026-04-06

### Added

- `LargeFileArtifact` — external-content artifact for large files (model
  weights, embeddings, HDF5) stored outside Delta Lake
- `AppendableArtifact` — external-content artifact representing one record
  within a shared JSONL file, supporting per-worker writes and consolidation
- `ConsolidateAppendables` curator operation for merging per-worker JSONL files
- `AppendableGenerator` and `LargeFileGenerator` example operations
- `files_root` parameter on `PipelineManager.create()` — threads through
  `PipelineConfig`, `RuntimeEnvironment`, `ArtifactStore`, and all executor
  layers for external-content artifact storage
- `files_dir` threaded to creator operations via `ExecuteInput`
- `DispatchHandle` abstract base class — lifecycle handle for in-flight backend
  work with `dispatch()` / `is_done()` / `collect()` / `cancel()` semantics
- `UnitResult` dataclass — typed dispatch results replacing `list[dict]`
- Artifact-ID materialization — inputs materialize as `{artifact_id}{extension}`
  instead of `{original_name}{extension}`, eliminating name collisions
- Filesystem match map (`build_filesystem_match_map`) for linking output files
  back to source inputs via artifact-ID prefix matching
- Human-readable name derivation (`derive_human_names`) restores original names
  after lineage is established
- `num_files` parameter on `RecordBundleGenerator` for multi-file output
- External file storage tutorial (`11-external-file-storage`)

### Changed

- Orchestration layer migrated from `dict` to `UnitResult` throughout dispatch,
  result aggregation, and backend log capture
- Updated cancellation docs for auto-scancel and `DispatchHandle`
- Updated execution flow concepts page
- Re-ran first-pipeline tutorial with clean Prefect logging output

### Fixed

- Process/thread leak from unfinalized `PipelineManager` instances —
  `ThreadPoolExecutor` threads now cleaned up via `__del__`, context manager
  (`with PipelineManager.create(...) as pipeline:`), and `atexit` handler
- `finalize()` is now idempotent — safe to call multiple times, returns cached
  summary on subsequent calls
- `activate_server()` no longer stacks Prefect `SettingsContext` objects — exits
  the previous context before entering a new one
- Prefect logging suppressed before import triggers dict-config
- `_handle_artifact_result` now honors `ArtifactResult.lineage` instead of
  silently dropping it
- `contextvars` propagation to dispatch handle background threads
- Added missing `finalize()` calls to 7 pipelines across 4 tutorial notebooks
  (`02-resume-and-caching`, `04-error-visibility`, `07-slurm-execution`,
  `10-slurm-intra-execution`)

### Refactored

- Renamed `RecordBundle` to `Appendable` across the codebase

## [0.1.2a4] - 2026-04-03

### Added

- `SlurmIntraBackend` for zero-latency `srun` dispatch within an existing SLURM
  allocation (`salloc` session) — bypasses the scheduler queue entirely
- SLURM intra-allocation tutorial and demo script
- GPU execution defaults — sequential `max_workers=1` for GPU steps to avoid
  CUDA context conflicts, automatic `MASTER_PORT` allocation
- `skip_cache` pipeline parameter to force re-execution of all steps
- Prefect server discovery improvements — version mismatch detection, stale
  process warnings, multi-source resolution
- "Using Pixi" getting-started page covering environments, tasks, shells, and
  workspaces

### Changed

- Rewrote getting-started documentation pages and README with relative links
- SLURM logs now route into the pipeline runs directory instead of the working
  directory
- Step output isolation via `step_run_id` — each step run writes to a unique
  subdirectory, preventing collisions on re-runs

### Fixed

- Subprocess re-import guard — prevents user scripts from being re-executed
  when workers spawn child processes
- VS Code kernel slowness workaround restored to installation page

### Refactored

- Separated sandbox path computation from directory creation for testability

## [0.1.2a3] - 2026-04-01

### Fixed

- Release workflow now produces correct version — switched from hardcoded
  `version` in `pyproject.toml` to dynamic versioning via `hatch-vcs` (derives
  version from git tags at build time)
- Added `__version__` runtime export to `artisan` package

## [0.1.2a2] - 2026-03-17

### Added

- Prefect Cloud support — `discover_server()` now reads Prefect profiles as a
  fallback and skips health checks for Cloud URLs
- "Connect to Prefect" how-to guide covering self-hosted, Cloud, SLURM, and
  discovery priority
- "Using Claude Code" Getting Started page

### Changed

- Rewrote Getting Started documentation: installation (actions first, dropdowns
  for explainers), orientation (Diataxis table, expanded abstractions), and
  index descriptions
- Updated `activate_server()` to use Prefect v3 settings API (`model_copy`)
- Trimmed README — removed duplicated content, added Prefect server note after
  Quick Example
- Re-executed first-pipeline tutorial notebook with current outputs

### Fixed

- Skills directory path (`.claude-plugin/` → `skills/`)
- Removed fake `/plugin install` commands from Using Claude Code page
- Storage description ("JSON strings" → "JSON content serialized as bytes")
- Node.js listed as core dependency (now clarified as docs-only)
- Cross-reference anchors in tooling-decisions and comparison-to-alternatives

### Removed

- `first-pipeline.md` (replaced by the existing tutorial notebook)

## [0.1.2a1] - 2026-03-16

### Added

- `CompositeDefinition` base class for bundling operations into reusable units
- Collapsed and expanded composite execution modes
- Composite provenance tracking
- Pipeline cancellation via `SIGINT` / `Ctrl+C` with `StepTracker`
- `WaitOperation` example for testing cancellation
- `ProvenanceStore` for provenance queries
- `walk_forward_to_targets` traversal function
- Metric type preservation through tidy/wide DataFrame pipeline
- Claude Code skills: `/write-operation`, `/write-composite`, `/write-pipeline`,
  `/write-docs`
- Integration tests for composites, cross-pipeline, cache policies, error
  handling, filter, interactive filter, multi-input, step overrides, and
  topology gaps
- Community guidelines (CONTRIBUTING.md, CODE_OF_CONDUCT.md, SECURITY.md)
- Conda recipe (`recipe/meta.yaml`)
- Tutorials: run-vs-submit, resume-and-caching, batching, error visibility,
  storage-and-logging, step overrides, SLURM, provenance graphs, lineage
  tracing, timing analysis, composites

### Changed

- Rewrote `Filter` to use forward provenance walk for metric discovery
- Rewrote `InteractiveFilter` for parity with new Filter API
- Restructured tutorials into getting-started, pipeline-design, execution,
  analysis, and writing-operations sections
- Renamed package from `artisan` to `dexterity-artisan`

### Removed

- Chain executor and `ChainBuilder` (replaced by composites)

## [0.1.1] - 2026-03-05

### Added

- Initial open-source release of Artisan pipeline framework
- `PipelineManager` for orchestrating multi-step pipelines
- `OperationDefinition` base class for defining pipeline operations
- Built-in curator operations: `Filter`, `IngestData`, `IngestFiles`,
  `IngestPipelineStep`, `InteractiveFilter`, `Merge`
- Example operations: `DataGenerator`, `DataTransformer`, `MetricCalculator`
- Local and SLURM execution backends
- Delta Lake storage layer with content-addressed artifacts
- Provenance tracking with dual lineage (data + execution)
- Provenance graph visualization (macro and micro views)
- Pipeline timing analysis
- Caching and resume support
- Jupyter Book 2 documentation site

[Unreleased]: https://github.com/dexterity-systems/artisan/compare/v0.1.2a5...HEAD
[0.1.2a5]: https://github.com/dexterity-systems/artisan/compare/v0.1.2a4...v0.1.2a5
[0.1.2a4]: https://github.com/dexterity-systems/artisan/compare/v0.1.2a3...v0.1.2a4
[0.1.2a3]: https://github.com/dexterity-systems/artisan/compare/v0.1.2a2...v0.1.2a3
[0.1.2a2]: https://github.com/dexterity-systems/artisan/compare/v0.1.2a1...v0.1.2a2
[0.1.2a1]: https://github.com/dexterity-systems/artisan/compare/v0.1.1...v0.1.2a1
[0.1.1]: https://github.com/dexterity-systems/artisan/releases/tag/v0.1.1
