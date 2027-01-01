---
name: operation-write
description: Write, scaffold, or review an Artisan creator or curator OperationDefinition, including role contracts, lifecycle methods, exact lineage, and command environment declarations. Use composite-write to connect existing creators and artifact-write when defining a new artifact type.
---

# Write an Artisan Operation

Implement the requested transformation using existing artifact types and public
interfaces where possible: use `MetricArtifact` for lightweight scalar/JSON
summaries, `ArrayArtifact` (`draft_dense`/`draft_sparse` + `ArrayAxis`) for
typed dense or sparse n-body arrays, and domain artifacts for specialized
representations. When an `ArrayAxis` binds `subject_id` to an upstream artifact,
include that subject artifact occurrence in the operation's declared inputs or
direct parents so `resolve_array_references` resolves exact references at
execution time. Inspect a relevant installed operation (`artisan op list --load-module <app>`,
`artisan op describe <name> --load-module <app>`) before writing; existing
operations illustrate lifecycle structure, not permission to copy ad-hoc log or
manifest ZIP outputs. Start with
[lifecycles and callbacks](references/lifecycles-and-callbacks.md) and
[environments and hygiene](references/environments-and-hygiene.md), then check
installed docstrings (`inspect.getdoc`) for the exact lifecycle arguments. Do
not duplicate a full signature or configuration catalog in the new operation.

## Choose the lifecycle

- A **creator** transforms artifacts through preprocess, execute, and postprocess.
  Implement either native `execute_function` or argv-producing `execute_command`.
- A **curator** selects or ingests content with a read-only view of the store through
  `execute_curator`. It returns `PassthroughResult`, `ArtifactResult`, or the
  supported `ArtifactStreamResult` contract.

Do not mix curator and creator methods. `LocalRunner` runs creators, composites,
and curators. `ModalRunner` raises `TypeError` if selected for a curator, because
a curator reads the store. For creators, preprocess, postprocess,
and native Python run in the assigned worker, while a command may use a separate
declared tool environment. Curators remain top-level pipeline operations,
outside scientific composites and standalone `run_operation` or `Executor.run`
calls.

When a creator needs data-dependent nested calls under one outer step boundary,
bind them with `CalledOperation` and invoke `run_operation`; see
[lifecycles and callbacks](references/lifecycles-and-callbacks.md).
`CalledOperation` accepts creators and static `CompositeDefinition`s (bind all
required composite parameters in `CalledOperation.params` so composition
compiles statically at capture time). Command parents calling `run_operation` (including
`run_function_as_command = True`) must declare `calls_operations = True` so the
parent worker enables Unix-socket callback IPC (`ARTISAN_CALLBACK_*`, where
`definition` is optional when `selection_key` is passed). Nested callbacks
(`calls_operations = True` inside a callee or composite callback) are forbidden.
`CalledOperation.runner_resources` applies only to isolated/remote callees, and
Modal allows at most one distinct foreign tool environment on the parent and at
most one per isolated callback entry.

## Define a reviewable contract

Declare `name`, typed input/output specs (with optional `InputRole`/`OutputRole`
`StrEnum`s, validated against spec keys when declared), then parameters and
lifecycle methods. Parameters belong in a nested Pydantic `Params` model and
matching `params` field; document them with field descriptions or an Attributes
section. Omit both when unnecessary.

For each output, decide whether it is required and which parent roles it uses.
Creators and artifact-producing curators declare `derives_from` explicitly:
input parents, co-produced output parents, or `{"inputs": []}` for roots.
Each output occurrence needs a parent from every role unless the output spec
lists that role in `optional_parent_roles`. When an optional parent is used,
declare its exact reference. Passthrough outputs preserve existing identity.

Use existing public `InputSpec`, `OutputSpec`, and result models from
`artisan.schemas`. Consult their installed docstrings for materialization,
association, and output requirements rather than guessing option names.

## Keep each phase focused

Preprocess adapts input artifacts into plain prepared values. Wrap aligned
per-artifact values in `PerArtifact`; ordinary lists are shared values. Preserve
input order and occurrence indices alongside paths and other prepared data.
Declare `per_artifact_dispatch = False` only for intentional whole-batch work.
Per-artifact execute calls run within the assigned worker; a command may start
its own tool process. This setting does not create additional provider workers.

Execute performs the calculation. Native code receives `ExecuteInput`; command
code returns a literal argv list from its prepared input mapping. Use managed
commands, not a shell string or an unmanaged subprocess lifecycle. Write files
within the provided execution directory and return values for postprocess.

Postprocess drafts artifacts and names exact parents. Prefer
`inputs.ref(role, index=...)` when repeated occurrences are possible; an artifact
ID alone is ambiguous when the same content occurs twice. Use explicit
output-to-output references for co-produced relationships. Names and paths never
select lineage. Return drafts and let the framework finalize identity.

For declared associated artifacts, use the phase input's association accessors.
The captured membership, including an empty set, is part of the input contract.
Do not replace it with an ambient store query.

## Separate scientific outputs from operational diagnostics

Artisan records operational diagnostics in
`_artisan/diagnostics/<assignment_id>/<attempt>/<generation>/<delivery_id>/execution.json`
on every local and remote execution: per-phase timings, `CommandRecording`
(requested and wrapped argv, working directory, tool metadata, environment
variable names, exit codes, and secret redaction), bounded sanitized
`tool_output` (`stdout` and `stderr` on both success and failure),
`ObservedGPUHost`, and `execution_resources` (`ExecutionResourcesObservation`,
recording provider placement without affecting scientific identity). Failure
logs for closed scientific failures live separately under
`<runs_dir>/logs/failures/...`, and single-unit `replay_execution()` reproduces
a recorded unit from stored evidence.

Reserve `FileRefArtifact` for scientific payloads consumed downstream or
required by domain retention rules. Do not emit operational logs (`native.log`),
wall-clock durations, memory or GPU telemetry, host or container scratch paths,
or duplicate copies of inputs, configs, or typed outputs as `FileRefArtifact`.

`PublicationExport` omits `_artisan/diagnostics/`, whereas scientific artifacts
and `FileRefArtifact` carriers are immutable protected evidence. Uncompressed
operational paths inside artifacts cause `export_publication(..., redact=...)`
to fail with `ValueError`; DEFLATE-zipping them defeats raw-byte redaction
checks and leaks private paths. See
[environments and hygiene](references/environments-and-hygiene.md).

Let child tools write operational logs to `stdout` and `stderr` so Artisan
captures them into `tool_output.log`, which is framework-reserved via
`ExecuteInput.log_path`; do not redirect child logs into an output artifact or
write unrelated files to `tool_output.log`. Keep artifact bytes and semantic
metadata deterministic and portable:
exclude host paths, container scratch paths, mount-alias targets, OS usernames,
wall-clock timestamps, and archive member `mtime`s. Never call `Path.resolve()`
or `os.path.realpath()` on `external_root` or paths derived from it.

## Declare software without provisioning

For commands, use `Environment.from_pixi(...)` from `artisan.schemas` and keep the
manifest, lockfile, activation scripts, and supported local package inputs in the
application distribution. `name=` selects a named Pixi environment. A declaration
performs no installation. Choose the packaging tier that fits the dependency:

1. **First-party adapters and Python wrappers:** declare `{ path = "." }` (or a
   subdirectory under the manifest root) using any standard PEP 517 backend
   (`hatchling`, `setuptools`, `flit`, `maturin`, `scikit-build-core`,
   `uv_build`, etc.) so Artisan builds local wheels on demand with `uv` instead
   of committing prebuilt wrapper `.whl` files.
2. **Third-party or patched wheels shared across independent operations:** prefer
   PyPI or conda-forge, or host immutable wheels behind a static PEP 503 simple
   index and declare `{ version = "==...", index = "https://<host>/simple/<channel>/" }`.
   Pixi records and verifies a top-level `sha256:` entry in `pixi.lock` for
   index-resolved packages (including offline), whereas `#sha256=` fragments on
   `direct+https://` URLs are ignored during lock and install.
3. **Coupled operation families sharing a local wheel:** share one `pixi.toml`
   and `pixi.lock` with named `[environments]` and a sibling wheel directory
   beneath that manifest root. Artisan materializes unselected local `.whl`
   paths as 0-byte placeholders so each environment bundles only its selected
   wheels, while re-locking updates all environments in that manifest together.
4. **Pure-Python overlays on an existing locked base:** pass
   `Environment.from_pixi(base_manifest, name="default", extra_packages=(pkg_dir,))`
   for local pure-Python PEP 517 packages (`hatchling`, `setuptools`,
   `flit_core`, `uv_build`, etc.) whose dependencies are already in the base
   `pixi.lock`. For quick local prototyping, bare `LocalRunner()` also accepts
   unpackaged `.py` modules on `sys.path` / `PYTHONPATH` (non-cacheable,
   non-shadowing, outside `__main__`), whereas prepared `LocalRunner(environment=...)`,
   `ModalRunner`, and `SlurmRunner` require installed packages or `extra_packages`.

See [environments and hygiene](references/environments-and-hygiene.md).

`EnvironmentSource` hashes only the selected environment and platform slices
(`selected_manifest_sha256`, `selected_lock_sha256`), declared assets and
activation scripts, and semantic wheel digests (`wheel_sha256`), using scoped
host-local stat checks during lookup. Unselected Pixi environments, tasks, and
platforms, lint/docs/dev tool sections, TOML comments, and unpackaged
`project.readme` edits (when not packaged into the wheel or listed in `assets`)
do not invalidate caches. Custom Modal `base_image` overrides must provide `git`
when any locked environment contains `git+` PyPI dependencies.

The runner's environment supplies worker Python and native libraries. An
operation's `environment` supplies its command software; it does not move native
`execute_function` to another interpreter. `run_function_as_command=True` is the supported
Python child-process option and requires its importable operation and runtime
packages in the tool environment. Provider placement belongs to the pipeline,
not an operation-level compute selector or endpoint recipe.

Prepare missing software explicitly through the selected runner before execution.
Keep runtime weights/data and sensitive storage/runtime configuration out of the
canonical software recipe. An undeclared tool environment intentionally inherits
the worker; a missing declared target must fail instead of falling back.

An operation can declare `runner_resources`, `batch_strategy`, and `group_by`
defaults (`ZIP`, `ANCESTOR_DESCENDANT`, `COMMON_ANCESTOR`, `NAME`, or
`CROSS_PRODUCT`) for its submitted boundary. Keep provider-specific `extra` options
(such as `gpu_type`) out of portable operation `runner_resources` defaults so
local and Slurm runners remain valid. Sparse submission overrides retain omitted
fields. A composite enclosing the operation chooses its own worker allocation;
child resource requests are not combined automatically. On Modal, operational
resource overrides apply at call time via `Cls.with_options()` without deploying
a separate app (pass valid resources to `prepare()` only to satisfy upfront
validation); for other runners whose prepared profile depends on resources,
prepare with the same effective overrides.

## Package and verify

Put application definitions in importable installed modules or layer a
pure-Python local package onto a locked base environment with
`Environment.from_pixi(..., extra_packages=(pkg_dir,))` for prepared, Modal,
and Slurm runners (unpackaged `.py` modules on `sys.path` / `PYTHONPATH` are
supported only for quick local prototyping on bare `LocalRunner()` and
standalone CLI/readers). Supply trusted
initializer modules through `application_modules` to pipeline create/resume and
runner preparation when registrations are needed. Workers verify that code's
software coverage before decoding live calls; a driver-only import or a stored
module name is insufficient authorization. See
[lifecycles and callbacks](references/lifecycles-and-callbacks.md).

Make every user-facing operation discoverable through the application's single
catalog contract: list its module path in `__artisan_operations__` on the
application package (sourced from a plain-string catalog module, never eager
imports in `<app>/__init__.py` or `<app>/operations/__init__.py`), keep heavy
or optional runtime dependencies out of module top-level imports, and keep a
static completeness test so new operations cannot drift out of discovery.
Verify discovery with `artisan op list --load-module <app>` or
`artisan.registry.discover(["<app>"], include_environment=False)`. See
[lifecycles and callbacks](references/lifecycles-and-callbacks.md).

Test pure scientific logic directly when useful, then check the actual lifecycle.
Use `run_operation` or `Executor.run` for local creator/composite execution and
verification without a store, or a small pipeline for curator and durable
acceptance behavior. Keep the executor open while using temporary carriers. Test
relevant empty/required outputs, parameter errors, duplicate input occurrences,
and exact lineage. Use real admission and accepted fixtures for persistence
checks; mocked rows do not prove producer authority. Report separately any
untested provider or external-tool path.
