# Python API Lookup

Find an interface in the public packages below, then inspect its installed
signature and docstring for arguments, defaults, return values, and exceptions.

## Find an interface

| Task | Public package | Start with |
| --- | --- | --- |
| Run a pipeline, inspect status, or list runs | `artisan.orchestration` | `PipelineManager`, `PipelineConfig`, `StepFuture`, `StepResult`, `StepStatus`, `StepDisposition`, `CancellationStatus`, `list_runs`, `run_status`, `RunStatus`, `RunStepStatus`, `ActiveUnitProgress` |
| Abandon an interrupted step or resolve unknown ownership | `artisan.orchestration`, `artisan.storage.io.repair` | `abandon_unfinished_step`, `AbandonStepResult`, `repair_store`, `RepairReport` |
| Reuse a saved step in the same store | `artisan.orchestration` | `PipelineManager.get_step`, `OutputReference`, `StepResult.output`, `StepFuture.output` |
| Cancel a pipeline or a dispatched unit | `artisan.orchestration` | `StepFuture.dispatched_attempts`, `PipelineManager.cancel_unit`, `PipelineManager.cancel` |
| Replay a single failed or completed execution | `artisan.orchestration` | `replay_execution`, `ReplayResult` |
| Declare artifact parents and results | `artisan.schemas` | `ArtifactResult`, `ArtifactResult.add_artifact`, `ArtifactStreamResult`, `PassthroughResult`, `LineageMapping`, `OutputSpec` |
| Match filenames inside an operation | `artisan.operations.lineage` | `match_outputs_to_inputs_by_stem` |
| Define an operation | `artisan.operations.base` | `OperationDefinition`, `PerArtifact` |
| Configure operations, policies, and storage | `artisan.schemas` | `BatchStrategy`, `RunnerResources`, `ToolSpec`, `StorageConfig`, `CachePolicy`, `FailurePolicy`, `GroupByStrategy`, `InputSpec` |
| Define and validate built-in or custom artifacts | `artisan.schemas` | `Artifact`, `ArtifactTypeDef`, `ArtifactTypes`, `CSVArtifact`, `MetricArtifact`, `ExecutionConfigArtifact`, `AppendableArtifact`, `ArrayArtifact`, `ArrayAxis`, `resolve_array_references` |
| Declare worker or command software | `artisan.schemas` | `Environment.from_pixi` |
| Prepare and place local work | `artisan.orchestration.runners` | `LocalRunner`, `DockerRuntime`, `ApptainerRuntime` |
| Invoke creators and composites inside an existing process | `artisan.execution` | `run_operation`, `Executor` |
| Select creator or static composite calls at preparation and submission (with optional `runner_resources`) | `artisan.execution` | `CalledOperation`, `run_operation(selection_key=...)` |
| Retain generated external files | `artisan.schemas` | `ExecuteInput`, `PostprocessInput`, `FileRefArtifact` |
| Reference external file installations in place | `artisan.schemas.external_artifacts`, `artisan.storage.external_access` | `ExternalFilesArtifact`, `ModelWeightsArtifact`, `ExternalFilesDescriptor`, `ExternalFile`, `prepare_external_files`, `expected_receipt_digest`, `verify_prepared_external_files` |
| Load and discover registered application operations and preview retention | `artisan.orchestration`, `artisan.registry` | `PipelineManager.create(application_modules=...)`, `bootstrap_applications`, `discover`, `list_operations`, `describe`, `describe_retention`, `capabilities` |
| Resolve typed configuration dependencies | `artisan.schemas` | `InputSpec.resolve_references`, `PreprocessInput.referenced_artifacts`, `PostprocessInput.referenced_artifacts`, `ArtifactResult.referenced_artifacts` |
| Run a command inside an operation | `artisan.utils` | `run_command`, `format_args` |
| Reuse built-in operations | `artisan.operations.curator`, `artisan.operations.examples` | `Filter`, `Merge`, `DataGenerator` |
| Compose operations | `artisan.composites` | `CompositeDefinition`, `CompositeContext`, `CompositeCall`, `CompositeRef` |
| Read stored artifacts and export inspection copies | `artisan.storage` | `ArtifactStore`, `PublicationExport`, `export_publication` |
| Inspect results, commands, logs, failures, and timing | `artisan.visualization` | `inspect_pipeline`, `inspect_step`, `inspect_metrics`, `inspect_arrays`, `inspect_csv`, `inspect_commands`, `inspect_failures`, `inspect_worker_log`, `PipelineTimings` |
| Build and render provenance graphs | `artisan.visualization` | `build_macro_graph`, `render_macro_graph`, `build_micro_graph`, `render_micro_graph`, `render_micro_graph_steps`, `display_provenance_stepper` |
| Discover and query bounded evidence | `artisan.inspection` | `list_inspections`, `describe_inspection`, `inspect_evidence` |
| Expose read-only inspection over MCP | `artisan_mcp` | `build_mcp_app` |
| Read installed operating guidance | `artisan.inspection` | `list_operating_guides`, `read_operating_guide` |
| Save and reload complete reports | `artisan.inspection` | `export_evidence`, `load_evidence_export` |
| Assess recorded metrics, export exact metric DataFrames, or compare selected attempts | `artisan.visualization` | `OutcomeSelection`, `read_metric_observations`, `MetricObservationSet.to_dataframe`, `AssessmentSpec`, `assess_outcomes`, `ComparisonSpec`, `MetadataKeyMatch`, `compare_runs` |
| Find which run and settings produced each result | `artisan.visualization` | `read_history`, `read_histories`, `StoreHistories` |
| Traverse provenance and project cardinality-checked lineage tables | `artisan.provenance` | `project_lineage`, `AnchorSpec`, `AncestorSpec`, `DescendantSpec`, `LineageHopSpec`, `LineageAmbiguityError`, `provenance_edges`, `walk_forward`, `walk_backward` |
| Read run-scoped membership, batch multi-hop lineage, and direct retained edges | `artisan.storage` | `ArtifactStore.provenance.load_accepted_membership_df`, `trace_ancestors_df`, `trace_descendants_df`, `load_direct_edges_df` |
| Implement a runner provider | `artisan.orchestration.runner_api` | `LocalRunner`, `AssignmentAttempt`, `AssignmentHandle`, `CuratorHandle`, `WorkerOwner`, `PreparedCalledOperation` |
| Emit single-unit in-flight diagnostic progress | `artisan.execution.progress` | `report_progress`, `PROGRESS_FILE_ENV` |
| Prepare and run workers on Modal | `artisan.modal` | `ModalRunner`, `ModalVolumeBinding`, `CANONICAL_MODAL_GPU_TYPES` |
| Inspect a Modal worker boundary or live calls | `artisan.modal` | `ModalSoftware`, `CallObservation`, `modal_owner_observations`, `inspect_modal_run`, `cancel_modal_run`, `ModalRunInspection`, `ModalCancelResult` |

For structured error definitions, see `artisan.errors`: `ArtisanError`,
`ArtisanErrorEnvelope`, and `ErrorCode`. See
[error handling](../concepts/error-handling.md#structured-failure-identity) for
how these relate to failed steps and execution records.

For a Modal worker handle, use `modal_owner_observations(handle.worker_owner)`
to read its bounded, redacted diagnostic snapshot. The frozen observations do
not prove cleanup: require `handle.worker_owner.ownership_state()` to be
`OwnershipState.CLOSED` separately. An audit of one provider call must also
verify its single SDK call ID, SDK call graph, and exact `ModalSoftware` identity;
the snapshot alone does not establish those matches.

## PipelineManager access conventions

Construct a manager with `PipelineManager.create()` or `PipelineManager.resume()`.
Use a step's `StepFuture` or `StepResult` to inspect its status, `get_step()` to
look up a saved result in the same run, and `ArtifactStore`,
`artisan.visualization`, or `artisan.inspection` to read stored data. To cancel
a dispatched unit, read its attempt identity from
`future.dispatched_attempts()` and pass it to that manager's `cancel_unit()`.

## Inspect the installed version

An editor's hover information and “go to definition” show the same source and
docstrings you can inspect from Python:

```python
import inspect

from artisan.orchestration import PipelineManager

print(inspect.signature(PipelineManager.run))
help(PipelineManager.run)
print(inspect.getsourcefile(PipelineManager))
```

For a Pydantic model, its JSON schema lists fields, defaults, constraints, and
declared field descriptions:

```python
from pprint import pprint

from artisan.schemas import BatchStrategy

pprint(BatchStrategy.model_json_schema())
```

From a terminal, Python's documentation viewer is available in the project
environment:

```bash
pixi run python -m pydoc artisan.orchestration.PipelineManager.run
```

Use `pixi run artisan --help` to find CLI commands, then append
`--help` to a command for its options.

## Find a working example

- [Build a pipeline](../how-to-guides/building-a-pipeline.md).
- [Configure execution](../how-to-guides/configuring-execution.md).
- [Cancel a dispatched unit](../concepts/execution-flow.md#cancel-one-dispatched-unit).
- [Prepare execute environments](../how-to-guides/execute-environments.md).
- [Write an operation](../how-to-guides/writing-creator-operations.md).
- [Call an operation without a pipeline](../how-to-guides/writing-creator-operations.md#call-operation-directly).
- [Select calls through run configuration](../how-to-guides/writing-creator-operations.md#select-calls-through-run-configuration).
- [Retain command-generated files](../how-to-guides/writing-creator-operations.md#retain-command-files).
- [Resolve configuration references](../how-to-guides/writing-creator-operations.md#read-typed-config-dependencies).
- [Write a composite](../how-to-guides/writing-composite-operations.md).
- [Inspect a particular run](../how-to-guides/inspecting-provenance.md#select-the-run-you-want-to-inspect).
- [Inspect bounded evidence locally](../how-to-guides/inspecting-evidence.md).
- [Export complete evidence](../how-to-guides/exporting-evidence.md).
- [Implement a runner provider](../contributing/coding-conventions.md#external-step-runner-providers).
