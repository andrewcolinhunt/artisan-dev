# Prepare Execute Environments

Declare a command's software with `Environment.from_pixi(...)`, then prepare it
through the runner that will execute the operation. The Pixi manifest and lockfile
are the source for native Pixi installations, OCI images, and Apptainer images.
Provider settings choose where to run that software.

Managed command execution, including `run_function_as_command=True`, currently requires
Linux x86_64 for preparation and launch. For native Python operations, the
default `LocalRunner()` can also use the current interpreter on Linux aarch64
and Apple Silicon macOS.

## Declare a tool environment

Keep `pixi.toml` and `pixi.lock` beside your operation package and include them in
its distribution. In an existing command operation, add this field:

```python
from pathlib import Path

from artisan.schemas import Environment

environment: Environment = Environment.from_pixi(
    Path(__file__).resolve().with_name("pixi.toml"),
)
```

This is a class-body fragment; the operation still needs its input/output specs
and lifecycle methods. Pass `name="tools"` to select a named Pixi environment.
The declaration records a location without installing anything at import time.
Several operations can import the same `Environment` constant. They share one
prepared installation for that definition and target; operation names and
composite call paths do not create additional installations.

Put dependencies and activation settings in the Pixi project. Commit its lockfile.
Preparation captures the manifest, lockfile, referenced activation scripts, and
supported package inputs. Additional source files can be listed under
`[tool.dexterity-artisan.environment]` with `assets = ["relative/path"]`. Files must stay
within the project; source paths cannot traverse symlinks. Installable packages
and wheels are the portable packaging path.

Activation settings and scripts can use only the captured files listed above, because
`$PIXI_PROJECT_ROOT` is the installation of the dependencies, not your checkout. If
one needs a file from a local package's source, list that file in `assets`.
Preparation stops when an activation variable names such a file that is not listed.
It cannot check settings that change on every activation.

### Choose how to package tool dependencies

Keep `Environment.from_pixi(...)` confined to its manifest root (no `..`
traversal and no symlinks) and choose the packaging approach that matches each
dependency:

1. **First-party adapters and Python wrappers (`{ path = "." }`):** declare a
   local source package beneath the manifest root that satisfies Artisan's
   static Hatch profile: `build-system.requires` specifying `hatchling`
   compatible with `1.31.0`, static `project.name` and `project.version`,
   explicit `packages` or `only-include`, no `..` in `force-include`, no `/`
   or `\` in `license-files`, an in-root `.gitignore` (even empty) whenever any
   parent directory has a `.gitignore` so Hatchling `1.31.0` stops at the
   package root and reproduces identical file selection in isolated builds, and
   no `[pypi-options] no-build = true` (which Pixi 0.83.0 rejects on local
   directory packages). Artisan builds deterministic derived wheels on demand
   instead of committing prebuilt wrapper `.whl` files.
2. **Third-party or patched wheels shared across independent operations:**
   prefer PyPI or conda-forge, or publish immutable wheels to a static PEP 503
   simple index and declare `{ version = "==...", index = "https://<host>/simple/<channel>/" }`.
   In Pixi 0.83.0, index-resolved packages record a top-level `sha256:` entry
   in `pixi.lock` that Pixi cryptographically verifies on download and honors
   under `PIXI_OFFLINE=true`. By contrast, Pixi 0.83.0 ignores `#sha256=`
   fragments on direct archive URLs (`direct+https://`) during lock and
   install. Each operation keeps its own `pixi.toml` and `pixi.lock` with
   independent cache keys and no duplicated wheel binaries.
3. **Coupled operation families sharing a local wheel:** use one shared
   `pixi.toml` and `pixi.lock` with named `[environments]` and a sibling wheel
   directory beneath that manifest root. During preparation, Artisan captures
   real bytes only for the selected environment's wheels and materializes
   unselected local `.whl` paths as 0-byte placeholders so
   `pixi install --locked` verifies the whole workspace without copying
   unselected wheel bytes into captured workspaces or container payloads.
   Re-locking the shared `pixi.lock` updates all environments declared in that
   manifest together.

### Layer pure-Python packages with `extra_packages`

When custom operations or composites only use dependencies already locked in a
base Pixi environment, layer them onto that base environment with
`Environment.from_pixi(..., extra_packages=...)` instead of duplicating
`pixi.lock` or modifying the base manifest:

```python
from pathlib import Path

from artisan.schemas import Environment

worker_env = Environment.from_pixi(
    Path("/path/to/base/pyproject.toml"),
    name="default",
    extra_packages=(Path("/path/to/my_experiment"),),
)
```

Each entry in `extra_packages` must be an explicit absolute directory path
without `..` or symlinks containing a minimal static Hatchling `1.31.0`
`pyproject.toml` (and a local `.gitignore` if the directory sits inside a
parent repository):

```toml
[build-system]
requires = ["hatchling==1.31.0"]
build-backend = "hatchling.build"

[project]
name = "my-experiment"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = []

[tool.hatch.build.targets.wheel]
packages = ["my_experiment"]
```

Artisan validates every overlay against the locked base environment:

- **No collisions:** overlay distribution names cannot collide with packages in
  the base environment or with sibling overlays.
- **No new third-party dependencies:** every entry in `[project].dependencies`
  must already be satisfied in the base `pixi.lock` (or by a sibling overlay),
  and `[project.optional-dependencies]` is unsupported. Give the package its own
  standalone `pixi.lock` when it introduces new third-party libraries.
- **Portable hashing and Modal layer reuse:** overlay files map to
  `.artisan-overlays/<canonical-name>` inside `EnvironmentSource` with zero host
  paths in `EnvironmentSource.digest`, build into deterministic wheels installed
  via `--no-index --no-deps --no-compile`, and on Modal live solely in the top
  `copy=True` `worker-code` layer so editing overlay code reuses cached
  `tool_dirs` and `worker-deps` layers.
- **No base `.pixi/envs/` mutation:** driver-imported overlay modules (for
  example via `PYTHONPATH`) resolve through the declared overlay selection
  without running `pip install` into the base environment.

The field applies to `execute_command()` and the child process used by
`run_function_as_command=True`. Preprocess and postprocess run in the Artisan worker.
A native `execute_function()` also runs in that worker and cannot switch Python
through this field. Python-as-tool operations need Artisan and the operation's
package installed in their tool environment. For a prepared native Pixi
target, the first command argument must resolve to an executable inside that
target's prefix. Use the executable name supplied by the environment.

## Prepare, then run

For your importable `Align` operation, prepare the software explicitly:

```python
from artisan.orchestration.runners import LocalRunner
from my_application.operations import Align  # Your installed operation package.

runner = LocalRunner()
runner.prepare(Align)
```

Then pass `step_runner=runner` to your pipeline submission, or use
`PipelineManager.create(..., default_step_runner=runner)`. Once prepared
locally, you can also invoke command operations directly with `run_operation` or
`Executor` without opening a pipeline; see
[Call without a pipeline](writing-creator-operations.md#call-operation-directly).

`prepare` installs or builds missing software. It prepares each distinct command
environment in a composite once and reuses existing compatible targets. If
parameters change which tools the composite uses, supply those parameters to
both preparation and submission.

If a creator uses [configuration-selected calls](writing-creator-operations.md#select-calls-through-run-configuration),
also pass the same `called_operations` mapping to `prepare()` and submission.
The parent worker routes worker-compatible callees in-process and routes
foreign-environment callees over parent-worker callback IPC — to isolated local
child workers on `LocalRunner` (native Pixi backend) or to deployed
`CallbackWorker` apps on `ModalRunner` (configured via `callback_app_names` for
foreign-tool callees or the derived `<app_name>-cb-<key>` default, with at most
one distinct foreign tool environment on the parent and at most one per isolated
callback entry). Set `CalledOperation.runner_resources` to override placement
resources on isolated local or remote callees (rejected for in-process callees).

For native Pixi preparation, set `PIXI_OFFLINE=true` to use packages already
available in the local cache. Preparation fails if required packages are
unavailable in offline mode.

Preparation uses the operation or composite's authored `runner_resources` by
default. A supplied `RunnerResources` model patches only its explicit fields,
matching submission. If you override the eventual allocation, pass the same
resource patch to preparation when the provider's prepared profile depends on it.
Nested children do not contribute separate worker allocations.

Preparation is reusable across operations, pipelines, and runner instances that
can access the same prepared cache or deployment. Another operation using packages
and tools from those same prepared targets needs no separate installation. A new
pipeline does not need to call `prepare` again. Repeating the call reuses completed
preparation.

Each submission resolves its distinct environments once, then binds every command
to those targets. Normal execution checks preparation records, required paths,
and runtime compatibility; it does not solve dependencies, install packages,
build images, or deploy a provider. Missing preparation requires an explicit
`prepare` call. There is no fallback to the worker's environment.

### Know where prepared software is stored

`LocalRunner` stores prepared software in `~/.cache/artisan/environments`, or in
`$XDG_CACHE_HOME/artisan/environments` if that is set. To use another folder for
every runner in a process, set `ARTISAN_CACHE_ROOT` to an absolute path. This does not move Pixi's
own package cache. An explicit `cache_root=` on a runner takes precedence.

An environment without local packages is one installation. Local packages, including
`extra_packages`, are stored separately on top of it:

- The locked dependencies are installed once, and every environment that locks the
  same ones uses that installation.
- Each version of your code gets its own small Python layer. After a code change,
  `prepare` builds only this layer.

Programs see one environment. `python` and the scripts that Python dependencies
install can import your packages, and `sys.prefix` is the dependency installation.
A local package cannot provide a top-level module name that a dependency also
installs, because it would hide the dependency's modules.
To find a program from Python, call `native_executable(target, name)` from
`artisan.orchestration.runner_api` instead of building a path from `target.prefix`,
because a program can be in either place.

### Treat prepared software as immutable

Software identity comes from `EnvironmentSource` sliced hashing: the selected
environment and platform slices of the manifest and lockfile, referenced source
files and build inputs, and narrowed `source_membership()` covering
`pyproject.toml`, configured package scan roots, `.gitignore`/`.hgignore`, and
Hatch `license-files`. Declared `project.readme` files are materialized as empty
placeholders when building local wheels, so editing a README does not invalidate
prepared targets unless that file is also packaged into the wheel (`packages`,
`only-include`, `force-include`, or `license-files`) or listed in
`[tool.dexterity-artisan.environment] assets`. Edits to unrelated Pixi
environments, tasks, platforms, TOML comments, lint/docs/dev tool sections, or
unrelated repository-root directories (such as `docs/`, `tests/`, or
`scripts/`) also do not invalidate prepared targets. Unselected local directory
packages in a shared lockfile still require static Hatch metadata for Pixi's
whole-workspace lock check. Changes to tracked inputs require preparation of a
new target. Submissions already resolved keep their selected target.

Artisan trusts completed managed installations. It does not hash installed
package files or an entire Apptainer image during normal execution. Do not edit
installed files inside a prepared target; change its source definition and
prepare again. Arbitrary edits or corruption inside an installation may go
undetected. This contract does not change artifact-content verification or
result acceptance.

Older preparation records require preparation again with the matching updated
core and provider versions. Re-preparing software leaves the Artisan store
format unchanged.

An operation with no `environment` declaration intentionally uses its worker's
software. `LocalRunner()` uses the current Python installation. For a separate
worker installation, pass another `Environment` as `LocalRunner(environment=...)`;
that project must include Artisan and the application packages. These two
declarations have different owners: the runner declares worker software, and
the operation declares command software. If both select the same native
environment, they share its installation and resolved target.

The default local runner observes the current interpreter without claiming a
locked dependency closure, so its results are not eligible for persistent cache
reuse. Use a prepared worker `Environment` when you need that guarantee.

### Remove unused environments

After preparing software, `LocalRunner.prepare` removes environments from the
same cache that nothing has used for 14 days. That includes environments that
other projects prepared there. `ModalRunner` does not
clean up.

To see what can go, and then remove it yourself:

```bash
artisan env prune --dry-run
artisan env prune
```

The command uses the same 14 days. Set another age
with `--older-than 30d`, or another cache with `--cache-root`. An environment that
a running process uses is always kept, and so are the installed dependencies of
every environment that remains. If you need a removed environment again, call
`prepare`.

The reported size leaves out files that are also hard-linked from Pixi's package
cache, because removing an environment does not free them.

Two options remove more:

- `--retired` removes all environments in folders that only earlier Artisan versions
  used, whatever their age. Do not use it while a project on this machine still runs
  such a version.
- `--images` removes Docker images that `prepare` built in this cache before the
  cutoff. Artisan does not record later uses of an image, so prepare it again if you
  still need it. Docker's build cache can keep the disk space until you run
  `docker builder prune`. Images that this cache has no record of are listed and
  kept.

Artisan does not remove Pixi's own package cache. Use `pixi clean cache` for that.

## Choose Pixi, Docker, or Apptainer

`LocalRunner(tool_backend="pixi")` is the default. Container execution uses the
same operation declaration and an explicit launcher. This setup fragment assumes
the launchers and base image are already available:

```python
from pathlib import Path

from artisan.orchestration.runners import ApptainerRuntime, DockerRuntime, LocalRunner

docker = DockerRuntime(executable=Path("/usr/bin/docker"))
runner = LocalRunner(
    tool_backend="apptainer",
    docker=docker,
    apptainer=ApptainerRuntime(executable=Path("/usr/bin/apptainer")),
    base_image="python:3.13-slim",
)
```

Call `runner.prepare(Align)` with your operation. For Docker execution, use
`tool_backend="docker"` and omit `apptainer`. Preparation builds the OCI image
from the locked Pixi project; Apptainer preparation converts that image to SIF.
The command runs in the chosen tool environment while the worker retains the
Python lifecycle. There is no second dependency list in a Dockerfile.

Operations sharing an Apptainer target reuse the prepared SIF. The current
launcher uses `--unsquash`, which extracts that SIF into temporary storage for
each command. Preparation reuse avoids rebuilding the image; it does not remove
this extraction cost. Native Pixi commands share the installed prefix directly.

The current launcher checks require Docker client/server 28.5.1 and Apptainer
1.5.4. Container preparation needs a local Docker daemon reachable through a
Unix socket. The base image must already be available to that daemon, match the
host's Linux architecture, and have no declared volumes or build hooks.
Running a prepared SIF needs Apptainer and access to the prepared files.
Check the installed runtime docstrings for supported host and GPU settings.

## Use a remote provider

A provider runner owns worker placement, hardware, credentials, and deployment.
Operations keep the same `Environment` declarations. Prepare the operation or
composite with that provider's runner, then pass the configured runner to
`pipeline.run(..., step_runner=runner)`. Do not set `ModalRunner` as
`default_step_runner` for pipelines that include curators: `ModalRunner`
executes creators and composites only and raises `TypeError` on curator steps,
which must run where the store can be read. Use a prepared
`LocalRunner(environment=...)` for them.

Modal places the worker in its prepared image. Slurm places it in a scheduled
allocation and uses the site's selected tool launcher. Provider installation and
resource configuration belong to the provider package; a local preparation does
not establish that a remote node can access or execute those targets.

See [Configure Execution](configuring-execution.md) for batching and placement,
and [Write Composite Operations](writing-composite-operations.md) for operations
that share a worker while using different tool environments.
