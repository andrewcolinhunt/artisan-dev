# Write Creator Operations

Write a creator to prepare inputs, run computation, and return artifacts with
explicit parents.

**Prerequisites:** [Operations Model](../concepts/operations-model.md),
[Orientation](../getting-started/orientation.md)

---

## Minimal working examples

### Transform existing data

A creator that consumes artifacts adds an `InputRole`, `inputs` spec, and
`preprocess`:

```python
from __future__ import annotations
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar

from pydantic import BaseModel, Field

from artisan.operations.base import OperationDefinition, PerArtifact
from artisan.schemas import (
    ArtifactResult,
    CSVArtifact,
    ExecuteInput,
    InputSpec,
    OutputSpec,
    PostprocessInput,
    PreprocessInput,
)


class ScaleData(OperationDefinition):
    name = "scale_data"

    class InputRole(StrEnum):
        DATASET = "dataset"

    class OutputRole(StrEnum):
        DATASET = "dataset"

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.DATASET: InputSpec(artifact_type="csv", required=True),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.DATASET: OutputSpec(
            artifact_type="csv",
            derives_from={"inputs": ["dataset"]},
        ),
    }

    class Params(BaseModel):
        factor: float = Field(default=2.0, ge=0.0, description="Multiplier for values.")

    params: Params = Params()

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {
            "datasets": PerArtifact(
                [
                    {
                        "path": a.materialized_path,
                        "parent": inputs.ref("dataset", index=index),
                        "name": a.original_name,
                    }
                    for index, a in enumerate(inputs.input_artifacts["dataset"])
                ]
            )
        }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        outputs = []
        for item in inputs.inputs["datasets"]:
            path = Path(item["path"])
            lines = path.read_text().splitlines()
            header, rows = lines[0], lines[1:]
            scaled = []
            for row in rows:
                parts = row.split(",")
                parts[1] = str(float(parts[1]) * self.params.factor)
                scaled.append(",".join(parts))
            out = Path(inputs.execute_dir) / path.name
            out.write_text(header + "\n" + "\n".join(scaled) + "\n")
            outputs.append(
                {
                    "path": str(out),
                    "parent": item["parent"],
                    "name": f"{item['name']}_scaled.csv",
                }
            )
        return {"outputs": outputs}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for item in inputs.memory_outputs["outputs"]:
            draft = CSVArtifact.draft(
                content=Path(item["path"]).read_bytes(),
                original_name=item["name"],
                step_number=inputs.step_number,
            )
            result.add_artifact("dataset", draft, sources={"dataset": [item["parent"]]})
        return result
```

---

## Generate data without inputs

For a source operation, omit `InputRole`, declare `inputs = {}`, and use
`derives_from={"inputs": []}` for its outputs. The default preprocess
returns an empty dict. Its execute method can create files directly:

```python
def execute_function(self, inputs: ExecuteInput) -> None:
    Path(inputs.execute_dir, "hello.csv").write_text("id,value\n1,42\n")
```

Build drafts from those files in postprocess and explicitly return roots:
`ArtifactResult(artifacts={"datasets": drafts}, lineage={"datasets": []})`. See
`DataGenerator` in `artisan.operations.examples` for a complete source operation.

## How data flows through the three phases

Artisan passes prepared inputs to execute, then passes its files and return
value to postprocess. Do not call one phase from another. See
[Operations Model](../concepts/operations-model.md#the-creator-lifecycle) for
the lifecycle and execution boundaries.

---

## Define metadata and role enums

Every operation needs a `name`. Operations with inputs may define an optional
`InputRole(StrEnum)` whose values match the `inputs` dict keys, and operations
with outputs may define an optional `OutputRole(StrEnum)` whose values match the
`outputs` dict keys. When declared, the framework validates this match at class
definition time.

```python
class MyOp(OperationDefinition):
    name = "my_op"
    description = "Short human-readable summary"

    class InputRole(StrEnum):
        DATA = "data"

    class OutputRole(StrEnum):
        PROCESSED = "processed"
        SCORES = "scores"
```

Generative operations (no inputs) omit `InputRole`.

---

## Declare inputs and outputs

### Inputs

Each entry maps a role name to an `InputSpec`:

```python
inputs: ClassVar[dict[str, InputSpec]] = {
    InputRole.DATA: InputSpec(artifact_type="csv", required=True),
}
```

By default, inputs are hydrated and materialized to files. Use `required=False`
for an optional role. See the [Python API](../reference/python-api.md) for the
complete input contract and available materialization options.

Set `materialize=False` for inputs you read directly through `artifact.content`,
such as metrics or configs.

(fixed-artifact-defaults)=
### Fixed artifact defaults

Set `InputSpec.default` to finalized artifacts when an input has a fixed default.
Continuing with `ScaleData` above, this subclass supplies a small default dataset:

```python
sample = CSVArtifact.draft(b"id,value\n1,2\n", "sample.csv").finalize()


class SampleScaleData(ScaleData):
    name = "sample_scale_data"
    inputs: ClassVar[dict[str, InputSpec]] = {
        "dataset": InputSpec(artifact_type="csv", default=(sample,)),
    }
```

With the subclass installed for your workers, `pipeline.run(SampleScaleData)`
uses that dataset. Direct calls through `run_operation` and `Executor.run`
also use it when the role is omitted. Pass `inputs={"dataset": [another_dataset]}`
to replace it. Pass `inputs={"dataset": []}` to supply an empty role subject to
ordinary validation. In a pipeline, a top-level `inputs=[]` requests no work.

The selected artifacts become ordinary recorded dependencies before execution.
Replay keeps the recorded selection even if the declaration later changes;
ordinary code and software compatibility checks still apply.
Defaults are fixed data, so parameters do not silently select different artifacts.
Normal grouping and shared-input rules still apply.

An external artifact default records a descriptor of existing files. Supply its
installation through the runner's normal external access configuration; selecting
a default does not download or materialize those files.

### Outputs

Map each output role to an `OutputSpec`. Set `derives_from` to declare its
allowed parent roles; select exact parents in postprocess. Each declared parent
role is required on every output occurrence unless explicitly optional:

```python
outputs: ClassVar[dict[str, OutputSpec]] = {
    OutputRole.PROCESSED: OutputSpec(
        artifact_type="csv",
        derives_from={"inputs": ["data"]},
    ),
    OutputRole.SCORES: OutputSpec(
        artifact_type="metric",
        derives_from={"outputs": ["processed"]},
    ),
}
```

A required output role must be present and contain at least one artifact.
Missing roles and empty required lists fail execution. Set `required=False`
when an output may legitimately be absent. This validates each returned output
role; it does not enforce a fixed number of outputs per input artifact.

### Optional parents on individual results

Use `optional_parent_roles` when a declared input or output role contributes to
only some results. For example, this output declaration requires a `source`
parent on every result and permits a `context` parent when that result uses it:

```python
from artisan.schemas import OutputSpec

result_spec = OutputSpec(
    artifact_type="metric",
    derives_from={"inputs": ["source", "context"]},
    optional_parent_roles=("context",),
)
```

Include the exact context reference in `ArtifactResult` whenever you use it.
The operation must validate which context applies; Artisan checks that every
supplied reference names an actual occurrence in the declared role. Making an
input role optional with `InputSpec(required=False)` does not make its output
parent optional.

For mixed input and output parents, `optional_parent_roles` applies by role
name. If both namespaces declare `context`, listing `"context"` makes it
optional in both. Use distinct role names when only one should be optional.

### Lineage patterns

| Pattern | Syntax | Use when |
|---------|--------|----------|
| Derived from input(s) | `{"inputs": ["role_name"]}` | Output transforms a named input |
| Derived from output | `{"outputs": ["role_name"]}` | Output derives from another output of the same operation |
| Derived from both | `{"inputs": ["reference"], "outputs": ["candidate"]}` | Output jointly uses an input reference and a newly produced candidate |
| Generative | `{"inputs": []}` | Output has no parents |

Passthrough and composite outputs use `derives_from=None`. Artifact-producing
curators follow the same explicit contract as creators. `{}` (empty dict) raises
`ValidationError`. You can combine `"inputs"` and `"outputs"`; each listed
role is required independently in its namespace unless its name is in
`optional_parent_roles`. In `add_artifact`, use input IDs or exact input
references for input parents and integer indices for sibling outputs. The
reference types keep identically named roles distinct.

---

## Add parameters

Inside the operation class, group algorithm-specific configuration into a
nested `Params` model. Annotate `params` with that exact model. Use Pydantic
`Field` for defaults and validation:

```python
class Params(BaseModel):
    scale_factor: float = Field(
        default=1.5, ge=0.0, description="Multiplier for values."
    )
    seed: int | None = Field(default=None, description="Random seed.")


params: Params = Params()
```

Access parameter values in lifecycle methods through `self.params`, such as
`self.params.scale_factor`. Override them either in direct calls
(`run_operation(MyOp, inputs=..., params={"scale_factor": 2.0})`) or at
pipeline submission:

```python
pipeline.run(definition=MyOp, inputs=..., params={"scale_factor": 2.0})
```

Parameterless operations omit both `Params` and `params`; see `MetricCalculator`
in `artisan.operations.examples`. Subclasses can inherit the pair unchanged or
replace both together. Flat algorithm fields on an operation are rejected.

---

(creator-preprocess)=
## Implement preprocess

Operations with inputs must implement `preprocess`; omitting it raises
`TypeError` at class definition. For generative operations, the default method
returns `{}`.

Return a dict of prepared values from `PreprocessInput`. Carry the exact source
ID and chosen name alongside each file path, as in `ScaleData`:

```python
def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
    return {
        "datasets": PerArtifact(
            [
                {
                    "path": a.materialized_path,
                    "source_id": a.artifact_id,
                    "name": a.original_name,
                }
                for a in inputs.input_artifacts["dataset"]
            ]
        )
    }
```

`inputs.input_artifacts` is a `dict[str, list[Artifact]]` keyed by role name.
Each artifact's `materialized_path` points to the file the framework wrote to
the sandbox. The input artifacts are always lists, even when `artifacts_per_unit=1`.

Wrap each per-artifact value in `PerArtifact`. With the default per-artifact
dispatch, execute receives a one-element list for that value. An ordinary list
is shared unchanged with every invocation, so using one for file paths repeats
the whole batch. Shared configuration can remain unwrapped. If the operation
intentionally handles the whole batch in one call, declare
`per_artifact_dispatch = False`.

### Non-materialized inputs

For inputs with `materialize=False` in the `InputSpec`, access content
directly instead of using file paths:

```python
def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
    configs = inputs.input_artifacts["config"]
    return {"config": PerArtifact([a.content for a in configs])}
```

### Associated artifacts

Declare `with_associated` on the input spec, then call
`inputs.associated_artifacts(artifact, "data_annotation")` to obtain that input's
related artifacts. Preserve the same input order when preparing values for
`PerArtifact`. See the [input model docstrings](../reference/python-api.md)
for association access and grouping methods.

The framework captures all declared associations together before checking either
cache. Their types and exact IDs, including empty memberships, become cache inputs.
Workers and diagnostic replay load those captured IDs: an association added after
capture appears on the next run, without changing a run already prepared. Use this
accessor for associations that affect an operation's result; a live store query is
not part of its cache identity.

---

## Implement execute

Every creator implements execute. It receives the prepared dict in `ExecuteInput`.
Write output files to `inputs.execute_dir` and read parameters from `self.params`.
Return in-memory results for postprocess to read through `inputs.memory_outputs`.

```python
def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
    outputs = []
    for item in inputs.inputs["datasets"]:
        path = Path(item["path"])
        transformed = do_something(path.read_text())  # Your transformation.
        out = Path(inputs.execute_dir) / path.name
        out.write_text(transformed)
        outputs.append(
            {
                "path": str(out),
                "source_id": item["source_id"],
                "name": f"{item['name']}_processed.csv",
            }
        )
    return {"outputs": outputs}
```

`ExecuteInput` is frozen. Do not mutate it or use another phase's working directory.

---

## Implement postprocess

Override `postprocess` when the operation produces artifacts; the default returns
`ArtifactResult(success=True)` with none.

`postprocess` receives the files found in each execute directory and the
collected returns from native Python calls. Collection also applies when
execute runs once. For example, a return of `{"score": 7}` becomes
`inputs.memory_outputs == {"score": [7]}`. Returning `{"score": [7]}`
gives the same result because Artisan concatenates list values. Managed
commands supply files and leave `inputs.memory_outputs` as `None`.

Build drafts under the declared output roles, as in `ScaleData`.
For complete external files, follow [Retain command-generated files](#retain-command-files).

`original_name` is the human name you choose. The framework preserves it and
never derives parents from it. Include a lineage declaration for every emitted
role, and exact parents for every derived draft. The `add_artifact` helper in
`ScaleData` constructs those records; equivalent manual mappings are also valid.

Choose names and content from the inputs, parameters and files alone. A result is
reused for equal inputs wherever they came from, so `inputs.step_number` and the
location of an input file are labels that must not affect what you write. In a
pipeline, input artifacts have no `origin_step_number`.

The framework finalizes and validates the returned drafts. Read the
[public model docstrings](../reference/python-api.md) for additional
`PostprocessInput` and `ArtifactResult` fields.

---

## Common patterns

### Metric outputs (in-memory)

For a generative metric role declared with `derives_from={"inputs": []}`,
return values from execute and explicitly declare a root in postprocess:

```python
def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
    return {"accuracy": 0.95, "f1": 0.87}


def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
    values = {k: v[0] for k, v in inputs.memory_outputs.items()}
    metric = MetricArtifact.draft(
        content=values,
        original_name="metrics",
        step_number=inputs.step_number,
    )
    return ArtifactResult(artifacts={"metrics": [metric]}, lineage={"metrics": []})
```

`MetricArtifact.draft()` accepts a `dict[str, Any]` for `content` (not bytes)
and JSON-encodes it internally. Because Artisan collects per-call return dicts
into lists, unwrap scalar values from `inputs.memory_outputs` before drafting a
single summary metric.

### Array outputs

Use `ArrayArtifact.draft_dense(...)` or `ArrayArtifact.draft_sparse(...)` with
`ArrayAxis` descriptors when an operation emits dense or sparse n-body arrays
(including vector-valued arrays and closed ordered categoricals). When any axis
sets `subject_id` to an upstream artifact's ID, include that subject artifact
occurrence in the operation's declared inputs (or direct parents) so
`resolve_array_references` can bind exact references without disk I/O. Keep
lightweight per-element metadata in `ArrayAxis.coords`, and emit separate
`ArrayArtifact` outputs for large or independent tracks.

### Multiple output roles

An operation can produce artifacts of different types in a single step. Declare
each as a separate output role with its own lineage:

```python
class OutputRole(StrEnum):
    DATASETS = "datasets"
    METRICS = "metrics"


outputs: ClassVar[dict[str, OutputSpec]] = {
    OutputRole.DATASETS: OutputSpec(
        artifact_type="csv",
        derives_from={"inputs": []},
    ),
    OutputRole.METRICS: OutputSpec(
        artifact_type="metric",
        derives_from={"outputs": ["datasets"]},
    ),
}
```

The `{"outputs": ["datasets"]}` pattern links each metric to a co-produced
dataset. Add the dataset first, retain the index returned by `add_artifact`,
then declare that index as the metric's parent:

```python
result = ArtifactResult()
dataset_index = result.add_artifact("datasets", dataset, sources={})
result.add_artifact("metrics", metric, sources={"datasets": [dataset_index]})
```

See `DataGeneratorWithMetrics` in `artisan.operations.examples` for a complete
implementation, and the
[Co-Produced Outputs tutorial](../tutorials/09-writing-operations/03-co-produced-outputs.ipynb)
for a step-by-step walkthrough of authoring this pattern.

(creator-explicit-lineage)=
### Explicit lineage

Every artifact-producing operation declares exact parents. `derives_from`
constrains the parent roles; `ArtifactResult.lineage` supplies the actual edges.
Each emitted role must appear in both `artifacts` and `lineage`. For roots, use
an empty list. For an optional role with no drafts, either omit it from both
maps or supply empty lists in both.

Manual mappings and `add_artifact` construct the same records. Given a draft
`config` and the `dataset_id` it references, these two functions are equivalent:

```python
from artisan.schemas import ArtifactResult, ExecutionConfigArtifact, LineageMapping


def manual_config(dataset_id: str, config: ExecutionConfigArtifact) -> ArtifactResult:
    return ArtifactResult(
        artifacts={"config": [config]},
        lineage={
            "config": [
                LineageMapping(
                    draft_index=0,
                    source_role="dataset",
                    source_artifact_id=dataset_id,
                )
            ]
        },
    )


def helper_config(dataset_id: str, config: ExecutionConfigArtifact) -> ArtifactResult:
    result = ArtifactResult()
    result.add_artifact("config", config, sources={"dataset": [dataset_id]})
    return result
```

`draft_index` addresses the draft's position within its output role. For a
co-produced parent, use `source_output_index` in the named output role instead
of `source_artifact_id`. Names may repeat; preserve list order after declaring
indices. Invalid indices, wrong-role IDs, missing parents, duplicate mappings,
and undeclared parent roles fail validation.

The helper requires `sources`: exact references from `inputs.ref(role, index=...)`
name input occurrences, strings name uniquely matching input IDs, integers name
sibling output indices, and `{}` declares a root. An ID that occurs twice in the
same input role is ambiguous; carry its exact reference through the phases, as
in `ScaleData`. The helper never chooses parents. Several parents from one role
are valid. For an output jointly derived from `data` and
`reference`, its spec lists both input roles and the operation supplies both:

```python
result.add_artifact(
    "aligned",
    aligned,
    sources={"data": [data.artifact_id], "reference": [reference.artifact_id]},
)
```

Artisan labels the declared parent set with a deterministic group ID. This
preserves the distinction between `S+A` and `S+B`; reference-only inputs do not
become parents because they happened to share an execution.

### Config references and ancestry

A config can contain `{"input": {"$artifact": dataset_id}, "scale_factor": 2}`.
Materialization substitutes the dataset's local path into the tool's config.
The producing operation separately declares `dataset -> config`, using either
form above and `derives_from={"inputs": ["dataset"]}`. The config's stored
reference remains unchanged.

For several referenced parents, an operation may call
`config.get_artifact_references()`, deduplicate those IDs, choose the corresponding
input roles, and declare them. The executor never scans config content for
parents. See `DataTransformerConfig` in `artisan.operations.examples` for a
parameter sweep that preserves every config's dataset ancestry.

### Read typed config dependencies

When preprocessing needs the referenced artifact objects, declare the config
input with reference resolution enabled:

```python
inputs = {
    "config": InputSpec(
        artifact_type="config", materialize=False, resolve_references=True
    )
}
```

Inside `preprocess` or `postprocess`, call
`inputs.referenced_artifacts(config)` for a config in
`inputs.input_artifacts["config"]`. The returned read-only mapping contains its
direct dependencies, keyed by artifact ID. Each dependency is hydrated and has
a local `materialized_path`; repeated references share the same object. Config
markers stay unchanged, and dependencies remain available through postprocessing.
Malformed IDs and missing or corrupt artifacts fail before preprocessing. A
referenced config retains its own markers when materialized. The input spec must
set `materialize=False` and retain `hydrate=True` (the default). Invalid
combinations fail when the spec is created.

For command execution, use these dependencies to prepare files under
`inputs.preprocess_dir`, then return those files as declared execute inputs.
Preprocess runs on the selected worker. Keep paths inside generated files valid
for the command's working directory and selected tool environment; arbitrary
file contents are not rewritten by command transport.

For example, this preprocess fragment embeds referenced UTF-8 text in a JSON
file. It uses the imports from `ScaleData` plus `json` and
`ExecutionConfigArtifact`:

```python
import json

from artisan.schemas import ExecutionConfigArtifact


def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
    paths = []
    for config in inputs.input_artifacts["config"]:
        if not isinstance(config, ExecutionConfigArtifact):
            raise TypeError("Expected an execution config")
        references = inputs.referenced_artifacts(config)
        payload = {
            "config_id": config.artifact_id,
            "contents": [
                Path(references[ref_id].materialized_path).read_text()
                for ref_id in config.get_artifact_references()
            ],
        }
        path = Path(inputs.preprocess_dir) / f"{config.artifact_id}.json"
        path.write_text(json.dumps(payload))
        paths.append(str(path))
    return {"config": PerArtifact(paths)}
```

The execute phase reads the prepared JSON file. Its contents have no dependency
on the original sandbox paths. Choose a format suited to your tool and data;
large or binary inputs need a different packaging choice.

Declare each output's config parent explicitly. Resolving dependencies does not
add lineage edges. Replay reloads the same referenced IDs and verifies their
content, so the source store and external content must remain available after
working-directory cleanup.
These resolved dependencies are not additional input roles or a pairing scheme.
When adopting a different input or output contract, increment the operation's
`version` to invalidate existing execution caches. Replay also checks the recorded
reference-resolution setting against the current input declaration.

### Command operations (external tools)

A command operation declares `ToolSpec` and implements `execute_command`.
Return the argument list; the framework invokes it in the execute directory and
captures its log and command evidence. Prepared per-artifact file values arrive
as scalar paths in this method.

The following complete operation copies each input CSV using the system `cp`
command. It requires `cp` in the selected environment:

```python
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar

from artisan.operations.base import OperationDefinition, PerArtifact
from artisan.operations.lineage import match_outputs_to_inputs_by_stem
from artisan.schemas import (
    ArtifactResult,
    CSVArtifact,
    InputSpec,
    OutputSpec,
    PostprocessInput,
    PreprocessInput,
    ToolSpec,
)


class CopyCsv(OperationDefinition):
    name = "copy_csv"

    class InputRole(StrEnum):
        DATASET = "dataset"

    class OutputRole(StrEnum):
        DATASET = "dataset"

    inputs: ClassVar[dict[str, InputSpec]] = {
        "dataset": InputSpec(artifact_type="csv"),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        "dataset": OutputSpec(
            artifact_type="csv", derives_from={"inputs": ["dataset"]}
        ),
    }
    tool: ToolSpec = ToolSpec(executable="cp")

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {
            "dataset": PerArtifact(
                [a.materialized_path for a in inputs.input_artifacts["dataset"]]
            )
        }

    def execute_command(self, inputs: dict[str, Any]) -> list[str]:
        source = str(inputs["dataset"])
        return [*self.tool.parts(), source, Path(source).name]

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        paths = [Path(f) for f in inputs.file_outputs if f.endswith(".csv")]
        sources = inputs.input_artifacts["dataset"]
        source_by_id = {a.artifact_id: a for a in sources}
        parent_ids = match_outputs_to_inputs_by_stem(
            [str(path) for path in paths],
            [(a.materialized_path, a.artifact_id) for a in sources],
        )
        result = ArtifactResult()
        for path, parent_id in zip(paths, parent_ids, strict=True):
            source = source_by_id[parent_id]
            draft = CSVArtifact.draft(
                content=path.read_bytes(),
                original_name=f"{source.original_name}.csv",
                step_number=inputs.step_number,
            )
            result.add_artifact("dataset", draft, sources={"dataset": [parent_id]})
        return result
```

Use relative output paths because the framework sets the command's working
directory. For another external tool, replace `ToolSpec` and the returned
arguments with its CLI. Keep preprocess and postprocess responsible for the
artifact boundary.

Here the operation calls the public matcher explicitly, choosing materialized
input basenames as its candidates. Unmatched or ambiguous names raise an error.
The framework never calls this helper. Tools whose filenames do not identify
parents can write an operation-owned manifest with relative output paths and
exact source IDs, then read it in postprocess. Command transport does not return
Python memory outputs.

`WaitTool` in `artisan.operations.examples` is another complete command example.
A Python `execute_function` that calls `run_command` manually is still a function
operation; that form runs where the lifecycle worker runs. For remote command
execution, follow [Run Remote Workers](running-remote-workers.md).

(retain-command-files)=
### Retain command-generated files

To retain a complete command output as a `FileRefArtifact`, copy it into
`inputs.files_dir` during postprocessing and draft the reference from that copy.
Artisan relocates referenced files into managed storage, verifies their bytes,
and removes the successful execution's sandbox. Files left in `execute_dir` or
`postprocess_dir` remain temporary. See the `PostprocessInput` docstring through
[Python API lookup](../reference/python-api.md#inspect-the-installed-version)
for the directory's lifetime and configuration contract.

Plain function creators can also write directly to `ExecuteInput.files_dir`;
they can use this postprocess pattern when selecting files after execution.

:::{note}
Reserve `FileRefArtifact` for scientific payloads. Artisan already captures
execution diagnostics — command records, bounded `tool_output` from
`tool_output.log` (command `stdout` and `stderr`), timings, and GPU/resource
metadata — in `_artisan/diagnostics/.../execution.json`, and writes failure
logs for closed scientific failures under `<runs_dir>/logs/failures/...` (see
[Debug Executions](debugging-executions.md#inspect-execution-diagnostics)). Let
tools log to `stdout` and `stderr` instead of packing `native.log` or telemetry
into a `FileRefArtifact`: `PublicationExport` omits `_artisan/diagnostics/`
while treating artifacts and file carriers as immutable protected evidence (see
[Export Publication Stores](exporting-publication-stores.md)). When a
scientific payload requires an archive `FileRefArtifact`, normalize member
order and timestamps (`mtime=0`) and exclude operational paths, because
compressed archives bypass raw-byte redaction checks.
:::

Add this variant to the `CopyCsv` module above. It keeps the same command
and explicit filename-matching contract, but returns file references. Each copy
gets its own staging subdirectory so repeated basenames cannot overwrite one
another. The original display name and extension remain separate from that path.

```python
import hashlib
import shutil

import xxhash

from artisan.schemas import FileRefArtifact


class RetainCsvFiles(CopyCsv):
    name = "retain_csv_files"

    outputs: ClassVar[dict[str, OutputSpec]] = {
        "dataset": OutputSpec(
            artifact_type="file_ref", derives_from={"inputs": ["dataset"]}
        ),
    }

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        if inputs.files_dir is None:
            raise ValueError("Configure managed file storage to retain command outputs")
        paths = [Path(f) for f in inputs.file_outputs if f.endswith(".csv")]
        sources = inputs.input_artifacts["dataset"]
        source_by_id = {a.artifact_id: a for a in sources}
        parent_ids = match_outputs_to_inputs_by_stem(
            [str(path) for path in paths],
            [(a.materialized_path, a.artifact_id) for a in sources],
        )
        result = ArtifactResult()
        for index, (path, parent_id) in enumerate(zip(paths, parent_ids, strict=True)):
            source = source_by_id[parent_id]
            staged = Path(inputs.files_dir) / str(index) / path.name
            staged.parent.mkdir(parents=True)
            shutil.copyfile(path, staged)
            with staged.open("rb") as stream:
                digest = hashlib.file_digest(stream, xxhash.xxh3_128).hexdigest()
            draft = FileRefArtifact.draft(
                path=str(staged),
                content_hash=digest,
                size_bytes=staged.stat().st_size,
                step_number=inputs.step_number,
                original_name=source.original_name,
                extension=source.extension,
            )
            result.add_artifact("dataset", draft, sources={"dataset": [parent_id]})
        return result
```

Hashing reads the copied file incrementally. Copying also leaves the command's
original output available if postprocessing fails. For tools whose filenames do
not identify parents, select files and their exact parent IDs from the tool's
output manifest instead. Separate paths do not force separate artifact IDs:
identical bytes and semantic metadata retain the existing deduplication behavior.

The same postprocess code runs on the selected local or remote worker. The
managed directory is local to that worker; the framework captures the selected
complete files before closing its scratch space. Retention requires the whole
execution unit to succeed, including postprocessing and verification. This does
not publish partial state from interrupted commands. Failed uploads can leave
unreferenced objects; their cleanup is outside this workflow.

Install the `CopyCsv` and `RetainCsvFiles` definitions in an application module
such as `example_ops.creators`. Run the variant with the local `cp` command in a
fresh temporary store, then hydrate the new references after the pipeline closes.
Prepare the operation through the selected runner before submitting:

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from artisan.operations.examples import DataGenerator
from artisan.orchestration import PipelineManager
from artisan.orchestration.runners import LocalRunner
from artisan.storage import ArtifactStore
from example_ops.creators import RetainCsvFiles

runner = LocalRunner()
runner.prepare(RetainCsvFiles)

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    pipeline = PipelineManager.create(
        name="retained-files",
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
        working_root=str(root / "working"),
        files_root=str(root / "files"),
        default_step_runner=runner,
    )
    generated = pipeline.run(DataGenerator, params={"count": 2, "seed": 42})
    retained = pipeline.run(
        RetainCsvFiles,
        inputs={"dataset": generated.output("datasets")},
        batch_strategy={"artifacts_per_unit": 2},
    )
    assert pipeline.finalize()["overall_success"]
    assert not any((root / "working").rglob("*.csv"))

    store = ArtifactStore(str(root / "delta"), files_root=str(root / "files"))
    ids = store.provenance.load_artifact_ids_by_type(
        "file_ref", step_numbers=[retained.step_number]
    )
    assert len(ids) == 2
    for artifact_id in ids:
        file_ref = store.get_artifact(artifact_id, artifact_type="file_ref")
        assert file_ref.read_content().startswith(b"id,x,y,z,score")
```

The origin-step lookup here selects files created in this fresh store. For an
existing store with cached steps or multiple runs, select the accepted output
IDs with `inspect_membership` or
[run-scoped inspection](inspecting-provenance.md#select-the-run-you-want-to-inspect).

(run-function-as-command)=
### Python body as a command (`run_function_as_command`)

Set `run_function_as_command=True` to run `execute_function()` in the declared
command environment.

```python
class EmbedSequences(OperationDefinition):
    name = "embed_sequences"
    run_function_as_command: ClassVar[bool] = True
    ...

    class Params(BaseModel):
        batch_size: int = Field(default=8, description="Sequences per batch.")

    params: Params = Params()

    def execute_function(
        self, inputs: ExecuteInput
    ) -> None: ...  # read input files, write output files to inputs.execute_dir
```

The framework supplies the command
(`artisan op run <module:Qualname> --params … --inputs …`) and uses the managed
command path. Declare software with `environment = Environment.from_pixi(...)`;
the runner prepares the target and places the worker. A container with Artisan
and the operation's package installed can also invoke the command directly.

This mode exchanges files across process boundaries. Validation happens at
class definition where possible:

- Prepared inputs are file paths, JSON-serializable. Wrap per-artifact
  values in `PerArtifact` — raw lists pass through whole, as shared
  data, to every per-artifact subprocess. Scalars belong in `Params`.
- Outputs are files written to `execute_dir`; `execute_function`
  returns `None` (a non-`None` return is a runtime error).
- Put per-run configuration in the nested `Params` model. Top-level
  fields, a `params` field not typed as the nested `Params` class, a
  `ToolSpec`, or an `execute_command` override all fail at import.
- `ExecuteInput.metadata` and `files_dir` are unavailable. Do not use
  `log_path`; log to stdout/stderr, which the framework
  captures to the unit log.
- The operation's module and Artisan must be importable wherever the command
  runs: installed in the container image (see
  [Op Container Images](op-container-images.md)), installed in the
  active environment locally.

| Op shape | Use |
|----------|-----|
| Python body that runs in the lifecycle worker | Plain function op |
| External binary with its own CLI | `tool` + `execute_command()` |
| Python function that runs in the command environment | `run_function_as_command = True` |

Each command starts a subprocess. For short transforms, measure that overhead
before choosing this execution form.

See `CsvHead` in `artisan.operations.examples` for the complete
reference implementation.

### Multi-input operations

When an operation consumes multiple input roles, set `group_by` to control
how artifacts are paired across roles, and use `inputs.grouped()` in
preprocess:

```python
from artisan.schemas import GroupByStrategy


class AlignOp(OperationDefinition):
    name = "align"
    group_by: GroupByStrategy | None = GroupByStrategy.ANCESTOR_DESCENDANT
    ...

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {
            "pairs": PerArtifact(
                [
                    {
                        "data": g["data"].materialized_path,
                        "reference": g["reference"].materialized_path,
                        "data_parent": inputs.ref("data", index=index),
                        "reference_parent": inputs.ref("reference", index=index),
                    }
                    for index, g in enumerate(inputs.grouped())
                ]
            )
        }
```

| Strategy | Behavior | Use when |
|----------|----------|----------|
| `ANCESTOR_DESCENDANT` | Follows accepted provenance from each candidate to its nearest target ancestor | Pair a derived stream with its upstream ancestor stream |
| `COMMON_ANCESTOR` | Pairs `k >= 2` parallel branches by mutual maximal shared ancestors (`1:1` / `1:N`) | Reconverge parallel diamond branches without relying on position or filenames |
| `ZIP` | Pairs by position (index-aligned), and fails if recorded ancestry shows a wrong pair | Inputs in a known, consistent order |
| `CROSS_PRODUCT` | Every combination across roles | Every input combined with every other |
| `NAME` | Pairs artifacts whose `original_name` stems match | Independently-ingested streams that share filename conventions but no ancestry |

`ANCESTOR_DESCENDANT`, `COMMON_ANCESTOR`, and `NAME` fail when nonempty inputs have no matches. See
[Pairing strategies](../concepts/operations-model.md#pairing-strategies) for the
matching rules.

#### Share one selected input across batches

Declare `shared_input_roles = ("reference",)` on a creator when every bounded
invocation uses the same selected artifact. Keep `reference` as an ordinary
required `InputSpec`; callers supply `[reference_artifact]` or an output reference
that resolves to exactly one occurrence. Two occurrences of the same artifact
are still two selections and fail validation, including when the other inputs
are empty. An empty selection of paired inputs creates no work.

Shared roles are excluded from pairing. A creator with
`ANCESTOR_DESCENDANT`-paired `data`
and `config` can therefore add a shared `reference` without making that artifact
part of ancestry matching. Pair ordering and batch bounds still apply to `data`
and `config`; each invocation receives one reference at index zero.

In your lifecycle methods, iterate the paired roles explicitly, for example
`zip(inputs.input_artifacts["data"], inputs.input_artifacts["config"], strict=True)`.
Use `inputs.ref("reference", index=0)` for its output lineage. The existing
`inputs.grouped()` method zips every role and is unsuitable for these unequal
stream lengths. Shared roles cannot be combined with independent whole-stream
inputs, and at least one nonshared role must remain.

The selected artifact participates in ordinary dependencies, cache identity, and
replay. To supply a shared artifact when the caller omits the role, set a
[fixed artifact default](#fixed-artifact-defaults) containing exactly one artifact.

#### Pairing by name

Use `NAME` for independent input streams with matching filename stems. Artisan
strips all extensions: `data.tar.gz` and `data.csv` both have the stem `data`.
It pairs stems shared by every role in sorted order.

```python
class JoinByName(OperationDefinition):
    name = "join_by_name"
    group_by: GroupByStrategy | None = GroupByStrategy.NAME

    class InputRole(StrEnum):
        sequences = "sequences"
        annotations = "annotations"
```

Each role must have unique stems among artifacts with an `original_name`;
duplicates raise `ValueError` during pairing. Both `run.log` and `run.cfg` have
the stem `run`. Encode their distinction in the base name
(`run_log.txt`, `run_cfg.txt`) when they need to coexist within one
role.

### Resources and execution config

Set defaults on the class. Override per-step at the pipeline level:

```python
class HeavyOp(OperationDefinition):
    name = "heavy_op"
    runner_resources: RunnerResources = RunnerResources(cpus=4, memory_gb=32, gpus=1)
    batch_strategy: BatchStrategy = BatchStrategy(
        artifacts_per_unit=5,
        estimated_seconds=3600.0,
    )
    ...
```

Keep provider-specific `extra` options (such as Modal `gpu_type` or Slurm
partition settings) out of class defaults so the operation stays portable across
runners; pass them at step submission with
`pipeline.run(..., runner_resources=...)`. See
[Configuring Execution](configuring-execution.md) for resource and batching
recipes.

---

## Common pitfalls

| Problem | Cause | Fix |
|---------|-------|-----|
| `TypeError: OutputRole values must match outputs keys` | Declared `OutputRole(StrEnum)` values diverge from `outputs` keys | Match `OutputRole` values to `outputs` keys (or omit `OutputRole`) |
| `TypeError: InputRole values must match inputs keys` | Declared `InputRole(StrEnum)` values diverge from `inputs` keys | Match `InputRole` values to `inputs` keys (or omit `InputRole`) |
| `TypeError: must implement preprocess()` | Creator with non-empty `inputs` but no preprocess | Override `preprocess()` |
| `TypeError: must set derives_from` | Creator output with `derives_from=None` | Set to `{"inputs": [...]}` or `{"inputs": []}` |
| `ValidationError` on `OutputSpec` | Used `{}` for lineage | Use `{"inputs": []}` for generative outputs |
| Empty artifacts after postprocess | Wrong file extension filter or missing files | Check `file_outputs` contents in the execute directory |
| Missing lineage | An emitted role or derived draft has no declaration | Return exact parents for each derived draft, and an empty list for roots |
| `ValidationError` on `LineageMapping` | Set both source fields, or neither | Use `source_artifact_id` for input parents or `source_output_index` for co-produced outputs |
| `LineageIntegrityError` | An index is outside its role, an input ID belongs to another role, or an ID matches repeated inputs | Preserve role-local output order and carry exact input references |
| `ValueError: materialize_as requires materialize=True` | Set `materialize_as` on a non-materialized input | Remove `materialize_as` or set `materialize=True` |

---

(call-operation-directly)=
## Call without a pipeline

Use `run_operation` to call a creator or static composite from Python. It runs the
normal phases and returns finalized artifacts and lineage without opening a store,
using a result cache, or installing software. Native computation runs in your
calling process; native inline definitions work without an application package.

This complete example returns a metric entirely in memory:

```python
from enum import StrEnum
from typing import Any, ClassVar

from artisan.execution import run_operation
from artisan.operations.base import OperationDefinition
from artisan.schemas import (
    ArtifactResult,
    ExecuteInput,
    MetricArtifact,
    OutputSpec,
    PostprocessInput,
)


class ConstantScore(OperationDefinition):
    name = "constant_score"

    class OutputRole(StrEnum):
        metrics = "metrics"

    outputs: ClassVar = {
        "metrics": OutputSpec(artifact_type="metric", derives_from={"inputs": []})
    }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {"scores": [7]}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        score = inputs.memory_outputs["scores"][0]
        return ArtifactResult(
            artifacts={
                "metrics": [MetricArtifact.draft({"score": score}, "score.json")]
            },
            lineage={"metrics": []},
        )


result = run_operation(ConstantScore)
assert result.artifacts["metrics"][0].is_finalized
assert result.artifacts["metrics"][0].values == {"score": 7}
```

For operations with inputs, pass finalized artifacts in `inputs={"role": [artifact]}`
and settings in `params`. Direct calls support implicit alignment, ZIP, and
CROSS_PRODUCT. Submit operations that use NAME, ANCESTOR_DESCENDANT, or
COMMON_ANCESTOR pairing to a pipeline.
To stay fileless, input specs must use `materialize=False`
and every phase must work without paths. The phase directory fields are then
`None`. A standalone native call using only memory creates no scratch directory
or command supervisor.

Supply `work_dir=Path(...)` when the operation materializes inputs, resolves
configuration references to files, uses a command adapter, or writes files itself.
Each call creates separate directories beneath that path. Files remain after
success or failure until you remove them. Keep them while using file-backed
outputs or supporting artifacts. A failed call raises and returns no result.

A referenced config remains an ordinary config artifact; its materialized JSON
keeps its artifact-reference markers. For a direct call, both the nested config
and its dependencies must be explicit references of the input config and supplied
in that input's `config_references` map. Missing nested dependencies fail before
operation phases run. The call does not retrieve them from a store.

The operation's execution method determines its process and software:

| Execution method | Where it runs | Software |
| --- | --- | --- |
| `execute_function` | Calling process | Your current Python installation |
| `execute_command` without `environment` | Subprocess | Caller's software installation |
| `execute_command` with `environment` | Subprocess | The declared, previously prepared environment |

Preprocess and postprocess remain in the calling process. `run_function_as_command=True`
uses the command path for a Python body and requires its existing file-based
contract. Managed commands preserve cancellation and cleanup; they do not create
pipeline steps. See [environment preparation](execute-environments.md) for setup.

An operation can call `run_operation` from any of its Python phases and use
the result before continuing. The child runs on the calling thread and has its
own input occurrences, artifact locators, and command scope when needed.
Overlapping calls from other threads in the same process raise an error.

Pass each child's inputs and captured context explicitly. For a file-backed
child, choose a `work_dir` outside directories the parent scans for its own
outputs. The parent decides which child results to keep and declares its
own output lineage using its own input references.

A parent can catch a child error and continue when command cleanup is confirmed.
If cleanup cannot be confirmed, further calls in the chain fail and the parent
cannot return a successful result.

### Supply declared supporting artifacts

A direct call cannot query a store for missing dependencies. Operations that request
associations accept `associations={("role", index, "artifact_type"): [artifact]}`.
Indices refer to the original supplied input streams before batching. An empty
sequence is explicitly known-empty; omitting required membership is an error.

Results keep any required generated referents in runtime support, so a composite
need not add public outputs just to keep those referents alive. For your own
`MakeConfig` and `Predict` definitions, the handoff pattern is:

```python
configured = run_operation(
    MakeConfig,
    inputs={"source": [source]},
    work_dir=work_dir,
)
prediction = run_operation(
    Predict,
    inputs={"config": configured.artifacts["config"]},
    config_references={
        ("config", 0): configured.referenced_artifacts("config", index=0),
    },
    work_dir=work_dir,
)
```

This fragment assumes one returned configuration and a caller-owned `work_dir`.
The accessor selects that exact output's direct references. Missing support raises;
it does not silently become an empty mapping. Support is excluded from result
serialization and does not publish a child graph. The next call still validates
its supplied references; it does not infer associations or historical producers.

### Use an executor for an owned lifetime

`Executor` retains sequential-call context and cleans up its own scratch files.
The following example continues with `ScaleData` defined above. Keep the executor
open while using its output files:

```python
from artisan.execution import Executor

source = CSVArtifact.draft(
    content=b"id,value\n1,10\n2,20\n", original_name="test.csv"
).finalize()
with Executor() as executor:
    artifact_result = executor.run(
        ScaleData,
        inputs={"dataset": [source, source]},
        params={"factor": 3.0},
    )
    assert artifact_result.success
    assert [edge.source_input_index for edge in artifact_result.lineage["dataset"]] == [
        0,
        1,
    ]
    assert len(artifact_result.artifacts["dataset"]) == 2
    assert all(
        artifact.content == b"id,value\n1,30.0\n2,60.0\n"
        for artifact in artifact_result.artifacts["dataset"]
    )
```

---

## Select calls through run configuration

Use `CalledOperation` to bind a callback key to a creator class or static
`CompositeDefinition`, fixed parameters, and optional `runner_resources` before
submitting the parent step. Supply the same selection to runner preparation and
submission. Inside a callback context, the parent calls `run_operation` with
`selection_key` (passing `definition` is optional: supplying it checks that the
class matches the configured target's identity; omitting it invokes the bound
target directly). When calling the same operations in a standalone program,
supply `definition` and explicit parameters and omit `selection_key`.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from artisan.execution import CalledOperation
from artisan.operations.examples import ConfiguredGenerator, DataGenerator
from artisan.orchestration import PipelineManager, StepStatus
from artisan.orchestration.runners import LocalRunner

selected = {"generator": CalledOperation(DataGenerator, params={"count": 1})}
runner = LocalRunner()
runner.prepare(ConfiguredGenerator, called_operations=selected)

with TemporaryDirectory() as directory:
    root = Path(directory)
    with PipelineManager.create(
        "configured-example",
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
        working_root=str(root / "working"),
        default_step_runner=runner,
    ) as pipeline:
        result = pipeline.run(ConfiguredGenerator, called_operations=selected)
        assert result.status is StepStatus.SUCCEEDED, result.error
        assert result.output_roles == {"datasets"}
        assert len(pipeline) == 1
```

`ConfiguredGenerator` calls the selected generator twice, with different seeds,
and returns two datasets through one parent step. Inside the parent, the call is:

```python
result = run_operation(
    DataGenerator,
    selection_key="generator",
    params={"seed": seed},
    work_dir=working_directory,
)
```

This fragment assumes a candidate `seed` and a caller-owned working directory.
Pass candidate inputs through the callback's `inputs` argument. Fixed parameters
such as `count` come from the captured selection. For creator callees, supply
required parameters such as a candidate seed at invocation if the selection
omits them, and provide an explicit fixed value for any parameter with a default
factory.

Submission checks prepared software without installing it, and configured calls
reuse the bound targets without looking up software again. Command operations
that call `run_operation` (including `run_function_as_command = True`) declare
`calls_operations = True` so the parent worker starts a local Unix-socket
`CallbackServer` and injects `ARTISAN_CALLBACK_*` into the command process. Tool
subprocesses do not need callee Python packages installed in their command
environment: `run_operation` talks back to the parent worker over that socket.
The parent worker routes worker-compatible callees (every declared command
environment is `None` or equals the worker environment) in-process, and routes
foreign-environment callees to isolated local child workers (`LocalRunner`) or
remote Modal `CallbackWorker` deployments (`ModalRunner`).

`CalledOperation` accepts both creator operations and static
`CompositeDefinition`s (bind all required composite parameters in
`CalledOperation.params` so composition compiles statically at capture time;
composite callbacks reject per-request `params`). Set
`CalledOperation.runner_resources` to override placement resources for isolated
local or remote callees (merged onto the callee's defaults); in-process
callees share the parent worker, reject `runner_resources` overrides with
`ValueError`, and cannot require more GPUs than the parent step. Nested
callbacks are forbidden: a callee (or any child of a composite callee) cannot
declare `calls_operations = True` or bind its own `called_operations`.

`LocalRunner` supports configured calls with the native Pixi backend. With
`ModalRunner`, pass the same `called_operations` mapping to `prepare()` and
the pipeline run. Callbacks whose tool requirements match the prepared worker
environment run in-process on the parent container; omit them from
`callback_app_names` (passing an in-process key raises `ValueError`). Isolated
callbacks that need a foreign tool environment route to a deployed
`CallbackWorker` app in the same `environment_name`, configured via
`callback_app_names` or the derived `<app_name>-cb-<key>` default (within
Modal's 64-character limit). Modal allows at most one distinct foreign tool
environment on the parent and at most one per isolated callback entry. Docker
and Apptainer tool delivery do not support configured calls.

Changing a selected operation or fixed setting changes the parent's cache
identity. Selecting a noncacheable operation disables parent reuse. The parent
must admit all result-affecting inputs/configuration, including seeds, or explicitly
bypass its cache. Child calls have no independent durable step or result cache;
the parent retains its declared outputs and reference support through normal
publication. Runtime handoff files live in command scratch and follow its existing
cleanup lifetime.

To [replay](debugging-executions.md) a parent execution, supply its configured
creator classes, configured static `CompositeDefinition`s, and any child classes
they compose in `definitions=(...)`. Artisan restores the recorded keys and
fixed settings.

---

(make-the-operation-discoverable)=
## Make the operation discoverable

Expose user-facing operations through a single package-level catalog so
`artisan op list`, `artisan op describe`, and `artisan.registry.discover()` find
them when a caller authorizes your application package:

1. Put your operation module paths (plain dotted strings, not imported classes)
   in a dedicated non-ancestor module such as `my_app/_operations_catalog.py`.
2. Re-export that sequence as `__artisan_operations__` from `my_app/__init__.py`.
   Keep `my_app/__init__.py` limited to schema registrations and string
   declarations, and keep `my_app/operations/__init__.py` free of eager
   operation imports—Python executes ancestor `__init__.py` files whenever a
   worker imports a single operation.
3. Keep operation modules import-cheap: defer heavy or optional runtime
   libraries (`torch`, native toolkits, optional extras) inside phase methods
   or isolated tool commands so discovery succeeds with base dependencies only.
4. Guard the catalog with a fast AST unit test that scans your operations tree
   without importing modules and asserts every concrete `OperationDefinition`
   module is listed (or explicitly excluded).

```python
# my_app/_operations_catalog.py
OPERATION_MODULES: tuple[str, ...] = ("my_app.operations.scale_data",)

# my_app/__init__.py
from my_app import schemas as _schemas  # noqa: F401
from my_app._operations_catalog import (
    OPERATION_MODULES as __artisan_operations__,
)
```

`bootstrap_applications(("my_app",))` imports only `my_app` (registering
artifact types without importing operation modules), whereas
`discover(["my_app"])` validates every declared module is within `my_app` and
imports each one individually for attribution and error isolation. Verify from
the shell:

```bash
artisan op list --load-module my_app
artisan op describe scale_data --load-module my_app --json
```

---

## Verify

Use `run_operation` or `Executor` from [Call without a pipeline](#call-operation-directly)
for quick local verification without a store.

For a persisted integration test, install `ScaleData` in an application module
such as `example_ops.creators`. Run it with a temporary store:

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from artisan.operations.examples import DataGenerator
from artisan.orchestration import PipelineManager, StepStatus
from example_ops.creators import ScaleData

with TemporaryDirectory() as directory:
    root = Path(directory)
    with PipelineManager.create(
        name="test_scale_data",
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
    ) as pipeline:
        generated = pipeline.run(DataGenerator, params={"count": 3, "seed": 42})
        step = pipeline.run(
            ScaleData,
            inputs={"dataset": generated.output("datasets")},
            batch_strategy={"artifacts_per_unit": 3},
        )
        assert step.status is StepStatus.SUCCEEDED, step.error
        assert step.succeeded_count == 1  # Three inputs in one accepted execution unit.
```

---

## Cross-references

- [Operations Model](../concepts/operations-model.md) — why the three-phase
  lifecycle exists
- [Configuring Execution](configuring-execution.md) — resources, batching,
  backends
- [Writing Curator Operations](writing-curator-operations.md) — filter, merge,
  ingest operations
- [Build a Pipeline](building-a-pipeline.md) — wiring operations into pipelines
- [Op Container Images](op-container-images.md) — the image contract behind
  `run_function_as_command` and external tool deployment
