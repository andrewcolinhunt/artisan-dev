# Pipeline Configuration

`PipelineConfig` holds a run's identity, storage roots, trusted application
modules, and execution defaults. A configured runner places the worker, and
dispatch supplies its storage and scratch settings. Operations declare tool
software independently through `Environment`.

## What the configuration captures

Run-wide settings include:

| Concern | Run-wide configuration |
| --- | --- |
| Identity | A human-readable name and a `pipeline_run_id` that identifies the run. |
| Storage | Local filesystem roots for Delta tables, staging, and managed external files (`require_local_storage()` restricts pipeline stores to local filesystems), plus local `StorageConfig` settings. Worker sandboxes also use a local working root. |
| Application definitions | Trusted installed modules that register custom operations and artifact types. Workers load the same resolved selection. |
| Execution defaults | The default lifecycle runner, failure policy, and cache policy. Steps and composites can override these defaults. |
| Recovery and debugging | Whether selected recorded claims may finish recovery, whether committed staging and sandboxes are retained, and whether caches are bypassed. |

Providers belong to pipeline defaults and explicit step overrides. `ModalRunner`
places creators and composites only (not curators, which run on `LocalRunner`
or an external provider that supports them, such as Slurm). Within a creator or
composite worker, individual commands may use separate prepared environments,
while isolated `CalledOperation` callees run in separate local child workers or
remote Modal `CallbackWorker` apps. See
[Configure Execution](../how-to-guides/configuring-execution.md) for runner,
environment, and policy choices.

Cache policy selects acceptable prior outcomes without changing computation
identity. Resume retains accepted steps and applies the policy to new
submissions. Recovery can finish previously claimed, verified work;
see [Staging preservation and recovery](storage-and-delta-lake.md#staging-preservation).

For current fields, types, and defaults, use the `PipelineConfig` entry in
[Python API](../reference/python-api.md).

## Why the configuration is frozen

Once constructed, configuration fields cannot be reassigned. This prevents
changing a run's roots or defaults while workers are using copies of them.
Build a new configuration and manager when you need different run-wide settings.

The frozen model does not freeze external state or recursively protect every
nested dictionary. Treat nested `StorageConfig` dictionaries as read-only too.
Local store files, external file installations, and provider resources can
change independently of the model.

## Load trusted application definitions

`PipelineManager.create()` and `resume()` combine `ARTISAN_LOAD_MODULES` with
explicit `application_modules`, then pass the resolved selection to workers.
Direct `PipelineConfig` construction uses only its explicit selection.

Supply trusted modules again when inspecting, repairing, resuming, or replaying
an application store. Recorded module names alone do not authorize imports.
Missing registration is a configuration error, not evidence of corrupt data. See
[Load application definitions](../how-to-guides/configuring-execution.md#load-application-definitions-in-every-process).

(where-the-run-id-comes-from)=
## Where the run id comes from

`PipelineManager.create(...)` generates a fresh run ID that includes the pipeline
name. `resume()` selects an existing run. Both methods build the manager's
configuration, which you can read as `pipeline.config`. Pass the defaults you
want for new steps when resuming, including any custom cache or failure policy.

Pipeline stores use the local filesystem. When `files_root` is omitted, it
defaults to a sibling `files` directory beside `delta_root`. Pass an explicit
`files_root` when managed external files should live in another local directory.

## Related pages

- [Building a Pipeline](../how-to-guides/building-a-pipeline.md) — create a manager
  and submit steps.
- [First Pipeline tutorial](../tutorials/01-getting-started/01-first-pipeline.ipynb)
  — run a complete local example.
- [Storage and Delta Lake](storage-and-delta-lake.md) — how roots, staging, and
  accepted results relate.
