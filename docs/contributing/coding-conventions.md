# Coding Conventions

Use these conventions when changing Artisan or writing an extension. See
[contributing](https://github.com/dexterity-systems/artisan/blob/main/CONTRIBUTING.md)
for environment setup and pull requests.

## Naming and organization

Name each module for the work it owns. Keep a rule and the code that
implements it together, including the small types and helpers a reader needs
to understand it. For example, a change to cache eligibility should have one
obvious home even when several callers check it. Start packages flat and add
a subpackage when several modules share a responsibility, as in `storage/cache`.

Use `snake_case` for files, directories, functions, and variables,
`PascalCase` for classes, and `UPPER_SNAKE_CASE` for constants. Use the
same term for a concept in code, tests, and documentation. Name a function
for the action it takes or the value it returns. A caller should be able to
tell whether a function reads, writes, or deletes an artifact.

Place domain operations in their own downstream package. Framework operations
belong under `operations/curator`, generic demonstration operations under
`operations/examples`, and new storage or execution behavior in the layer that
owns it. External scheduler providers belong in separate packages.

The [architecture overview](../concepts/architecture-overview.md) explains the
layer boundaries. Keep dependencies flowing toward lower layers. A schema
should not import an orchestrator, and a domain operation should not depend on
framework storage or dispatch internals.

## Source organization and readability

Arrange a file so someone opening it can find the function or class that
performs its main task. Group methods by the behavior they implement. Put
private helpers near the functions or methods that use them. Keep a shared
rule with the code responsible for it, even when several workflows use it.

Write the main path at a consistent level of detail. In a workflow, a reader
should be able to match each documented step to the code that performs it.
In a calculation, use intermediate names that explain the quantities in the
formula. Keep straightforward steps together. Extract a helper when its name
explains enough that the reader can continue at the call site without opening
it. A helper with one caller can serve that purpose.

Pass the result of one step to the next explicitly. If a reader needs to know
that a callback filled in a field before another function can use it, return
the value and pass it as an argument when possible. Show decisions where
their consequences matter. For example, input resolution can report empty
inputs. The workflow that skips the step should show that decision.

When reviewing a refactor, start at an ordinary caller. Can you find the
entry point, follow the normal behavior, and point to the code you would
change if one rule changed?

## Public imports

Public packages provide a docstring, curated re-exports, and an explicit
`__all__`. Downstream code and published examples import from these supported
packages:

```python
from artisan.operations.base import OperationDefinition, PerArtifact
from artisan.schemas import CSVArtifact, InputSpec, OutputSpec
```

Use the [Python API index](../reference/python-api.md) to find the package that
owns a workflow. Internal modules may import implementation modules directly;
they do not need to re-export every type.

When adding a public symbol, identify its supported use and update
`tests/test_public_api.py`. Do not expose a model from several facades solely
because it exists. Keep internal helpers private.

## Code style

- Use type annotations on function signatures and Google-style docstrings for
  public behavior.
- Use comments to explain decisions that the code does not make apparent.
- Validate inputs early and raise specific exceptions with useful context.
- Remove obsolete code when changing an interface; do not add compatibility
  shims for removed names.
- Use Ruff for formatting and import order:

```bash
pixi run -e dev fmt
```

## Operation contracts

Operations declare typed input and output roles and implement one execution
shape: a creator's command or Python function, or a curator's routing behavior.
Use a nested `Params` model for algorithm parameters. Keep parameter descriptions
with that model so schema discovery and users see the same explanation.

Use the authoring guides for working examples and validation requirements:

- [Creator operations](../how-to-guides/writing-creator-operations.md)
- [Curator operations](../how-to-guides/writing-curator-operations.md)
- [Composite operations](../how-to-guides/writing-composite-operations.md)
- [Artifact types](../how-to-guides/creating-artifact-types.md)

The framework validates role declarations, parameter models, lineage contracts,
and required outputs. Authoring tests should include a successful result, invalid
inputs, and the operation's meaningful failure cases. For per-artifact creators,
include more than one input per execution unit so batching mistakes are visible.

## External step-runner providers

Core supplies `LocalRunner`. Provider packages implement the contracts exported
by `artisan.orchestration.runner_api`. Users pass configured runner instances;
core does not reconstruct external providers from recorded names.

A provider implements `resolve` and `launch` for ordered units. A curator's unit goes
through them like any other, but only on a runner that subclasses `CuratorRunner` and
sets `supports_curators = True`. The dispatch of that unit has a `store_root`, which the
worker must be able to read. Resolution selects already prepared software. The worker invokes the shared core execution kernel;
providers do not implement their own lineage, cache acceptance, or persistence.

Each unit has a result handle, while a `WorkerOwner` retains the actual transport
and process resources. Result availability and worker closure are separate facts.
Partial launch errors must return ownership of every handle already created.
Cancellation acknowledgements report only what the provider can prove; an SDK or
scheduler acknowledgement alone cannot establish closure.

Inspect the installed interfaces:

```python
from artisan.orchestration.runner_api import (
    AssignmentHandle,
    LocalRunner,
    WorkerOwner,
)

help(LocalRunner.resolve)
help(LocalRunner.launch)
help(AssignmentHandle)
help(WorkerOwner)
```

Preparation is explicit and may install, build, or deploy. Resolution and normal
launch must not provision software. Bind transported work to the selected installed
code, prepared environments, exact admission, and output location before decoding
and invoking application code.

Provider tests should exercise real serialized worker entry, ordered units,
partial launch, malformed or mismatched replies, early results with later cleanup,
command cancellation, uncertain native execution, and diagnostic delivery. Run
those checks against the matched installed core and provider payloads. Mock SDK
success alone does not qualify remote execution.

Resume requires the configured provider instance again. See
[Configure Execution](../how-to-guides/configuring-execution.md) for placement and
[Run Remote Workers](../how-to-guides/running-remote-workers.md) for setup.

## Error handling

Raise an exception when execution cannot continue, or return an unsuccessful
operation result for an expected failure.
Do not catch an exception merely to discard it. Include relevant operation,
artifact, or input context in the error.

Framework code must preserve the original failure if recording also fails.
When collecting concurrent work, one failed future must not erase completed
siblings. Use the runner helpers above instead of duplicating dispatch or
failure-recording logic in examples and providers.

Keep these outcomes distinct:

- Invalid configuration or an invalid API call may raise before execution.
- A failed execution produces a terminal step result and available diagnostic
  evidence according to the failure policy.
- Cancellation requires evidence from the runner; a request alone is not proof
  that work stopped.

See [error handling](../concepts/error-handling.md) for user-visible outcomes and
[debugging executions](../how-to-guides/debugging-executions.md) for diagnosis.

## Docstrings

Document purpose, constraints, return values, and exceptions beside their
implementation. Use Google-style `Args`, `Returns`, and `Raises` sections where
needed; do not restate type annotations in prose.

When an API changes, update its docstring in the same change. Do not maintain
another copy of its signature or complete parameter list in a guide. See
[writing documentation](writing-docs.md#keep-one-authoritative-description).

## Testing

Tests mirror source structure under `tests/artisan/`; pipeline integration tests
live under `tests/integration/`. Use `test_<function>_<scenario>` names and cover
observable behavior, edge cases, and relevant errors.

For a refactor, verify the behavior existing callers rely on through the same
entry points. Cover results, errors, and meaningful side effects such as files
written. Those checks should still apply when private helpers move or disappear.

Markers distinguish pipeline integration from resource requirements. The
[development task list](contributor-tasks.md#dev-environment) describes
which suites need Docker or Modal credentials. Run the checks
appropriate to the change and the repository's required pre-PR checks.

CI runs the full tutorial suite on Linux and the first pipeline tutorial on
Apple Silicon macOS.
The `large_deposit` marker identifies the over-1-GiB deposit memory qualification:
the `bounded-storage` job owns it on supported Linux platforms, and the ordinary
CI integration stage excludes it. Keep that marker limited to tests with an
explicit CI owner. The local `test` task still includes it, while
`test-integration` excludes it by default to match CI (`test-large-deposit`
runs it directly); its existing Linux-only requirement is unchanged.

### Change the stored format

A store records its format version, and Artisan opens only its own version. Raise
`STORE_VERSION` in `artisan/storage/core/store_format.py` whenever earlier stores
stop matching the code. Two checks catch a change that forgot this:

- `STORE_FORMAT_DIGEST` covers the fields of every stored model that Artisan reads
  back and the columns of every built-in table. Its test fails when a shape
  changes. List a new stored model in `tests/fixtures/stored_format.py`.
- `tests/fixtures/saved_store.tar.gz` is a small store that the integration tests
  copy, open, repair, and extend. It fails when digests, encodings, or validators
  no longer accept what the same version wrote.

After raising the version, set the new digest from the failing test and rebuild the
saved store:

```bash
PYTHONPATH=tests pixi run -e dev python -m fixtures.saved_store
```

### Qualify Docker commands

Run the container cancellation and working-directory checks against a local
Docker engine, including Docker Desktop on Apple Silicon when qualifying macOS.
The shared setup prepares the pinned test image and selects its immutable ID:

```bash
qualification_dir="$(mktemp -d /tmp/artisan-docker-check.XXXXXX)"
git rev-parse HEAD > "$qualification_dir/commit.txt"
docker version > "$qualification_dir/docker-version.txt"
pixi run -e dev prepare-docker-tests --image-id-file "$qualification_dir/image-id"
ARTISAN_DOCKER_CWD_TEST_IMAGE="$(cat "$qualification_dir/image-id")" \
  pixi run -e dev test-docker \
  -q -ra --junitxml="$qualification_dir/qualification.xml"
```

The first setup may download the pinned base image; later runs reuse the cached
image. The tests create and remove their own containers. Required setup fails
before collection if Docker is unavailable or image preparation fails. Keep
the JUnit report, image ID, commit, and Docker version together, and verify that
every selected test passes without skips. The full and integration test tasks
also require these container checks; `test-unit` remains service-free.

Native platform checks and these container checks run in CI. Live Modal
checks use the
[qualification harness](https://github.com/dexterity-systems/artisan/blob/main/tests/qualification/modal/final_launch.py).
They require a configured account and allocate temporary cloud resources.
