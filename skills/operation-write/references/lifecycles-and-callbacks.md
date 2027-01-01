# Operation Lifecycles, Callbacks, and Discovery

Use this reference alongside `SKILL.md` when authoring creator or curator
operations, configured callbacks, or application discovery catalogs.

## Creator lifecycle contract

Creators implement `preprocess` (optional for source operations), either
`execute_function` or `execute_command`, and `postprocess`:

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
        factor: float = Field(default=2.0, ge=0.0, description="Value multiplier.")

    params: Params = Params()

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {
            "datasets": PerArtifact(
                [
                    {
                        "path": artifact.materialized_path,
                        "parent": inputs.ref("dataset", index=index),
                        "name": artifact.original_name,
                    }
                    for index, artifact in enumerate(inputs.input_artifacts["dataset"])
                ]
            )
        }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        outputs = []
        for item in inputs.inputs["datasets"]:
            path = Path(item["path"])
            lines = path.read_text().splitlines()
            scaled = [lines[0]]
            for row in lines[1:]:
                col0, col1 = row.split(",")
                scaled.append(f"{col0},{float(col1) * self.params.factor}")
            out = Path(inputs.execute_dir) / path.name
            out.write_text("\n".join(scaled) + "\n")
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

### Command creator example (`execute_command` + `ToolSpec`)

Command creators declare `tool: ToolSpec` and override `execute_command(self, inputs)` instead of `execute_function`. For authored commands, Artisan unwraps single-element lists produced by `PerArtifact` slicing before calling `execute_command`, runs the command with `execute_dir` as its working directory, and collects files written there into `PostprocessInput.file_outputs`:

```python
from __future__ import annotations

from pathlib import Path
from typing import Any, ClassVar

from artisan.operations.base import OperationDefinition, PerArtifact
from artisan.schemas import (
    ArtifactResult,
    CSVArtifact,
    InputSpec,
    OutputSpec,
    PostprocessInput,
    PreprocessInput,
    ToolSpec,
)


class HeadCSV(OperationDefinition):
    name = "head_csv"

    inputs: ClassVar[dict[str, InputSpec]] = {
        "dataset": InputSpec(artifact_type="csv", materialize=True),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        "dataset": OutputSpec(
            artifact_type="csv",
            derives_from={"inputs": ["dataset"]},
        ),
    }

    tool: ToolSpec = ToolSpec(executable="python", subcommand="-c")

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {
            "item": PerArtifact(
                [
                    {
                        "path": str(artifact.materialized_path),
                        "out_name": f"{artifact.artifact_id}_head.csv",
                    }
                    for artifact in inputs.input_artifacts["dataset"]
                ]
            )
        }

    def execute_command(self, inputs: dict[str, Any]) -> list[str]:
        item = inputs[
            "item"
        ]  # Single-element PerArtifact slice is unwrapped to a dict.
        script = (
            "from pathlib import Path; import sys; "
            "lines = Path(sys.argv[1]).read_text().splitlines()[:5]; "
            "Path(sys.argv[2]).write_text('\\n'.join(lines) + '\\n')"
        )
        # Relative output path writes inside execute_dir (the command cwd).
        return [*self.tool.parts(), script, item["path"], item["out_name"]]

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        files = {Path(p).name: Path(p) for p in inputs.file_outputs}
        result = ArtifactResult(artifacts={"dataset": []}, lineage={"dataset": []})
        for index, artifact in enumerate(inputs.input_artifacts["dataset"]):
            out_path = files[f"{artifact.artifact_id}_head.csv"]
            draft = CSVArtifact.draft(
                content=out_path.read_bytes(),
                original_name=f"{artifact.original_name}_head.csv",
                step_number=inputs.step_number,
            )
            result.add_artifact(
                "dataset",
                draft,
                sources={"dataset": [inputs.ref("dataset", index=index)]},
            )
        return result
```

### Exact lineage declaration patterns

| Pattern | `OutputSpec.derives_from` | Notes |
| --- | --- | --- |
| From input role(s) | `{"inputs": ["dataset"]}` | Supply `inputs.ref(role, index=...)` (or IDs when unique) in `add_artifact`. |
| From co-produced output | `{"outputs": ["processed"]}` | Reference sibling outputs by 0-based integer index in the same result. |
| Joint input + output | `{"inputs": ["ref"], "outputs": ["pred"]}` | Every listed role is required unless named in `optional_parent_roles`. |
| Generative root | `{"inputs": []}` | Return explicit empty lineage (`lineage={"role": []}`) for that role. |

- `derives_from={}` raises `ValidationError`. Passthrough curator outputs and
  composite outputs leave `derives_from=None`.
- Use `optional_parent_roles=("context",)` when a declared parent role applies
  only to some output occurrences; `InputSpec(required=False)` does not make a
  lineage parent optional.
- Set `InputSpec(materialize=False)` for inputs read directly from memory
  (metrics, configs). Use `InputSpec(default=(artifact,))` for fixed finalized
  defaults.

## Curator lifecycle contract

Curators implement only `execute_curator(self, inputs: CuratorInput, step_number: int, artifact_store: ArtifactStore)` and return one of three result types:

- **`PassthroughResult(success=True, passthrough={"role": [ids]})`:** route or
  filter existing committed artifact IDs without creating new artifacts.
- **`ArtifactResult(artifacts=..., lineage=...)`:** create new drafts with
  explicit lineage (`derives_from` on static outputs, or empty `outputs = {}`
  for dynamic roles whose artifacts are roots).
- **`ArtifactStreamResult(items=emissions(), metadata=...)`:** yield
  `ArtifactEmission(role=..., artifact=draft, sources=...)` one at a time for
  bounded-memory ingestion; requires static output roles and input-parent or
  root (`sources={}`) lineage. Do not mutate or retain a yielded draft.

An output role keeps the order and the repeats of the returned IDs or drafts.

A curator is reused when it read only its inputs: store methods called with the IDs of
inputs or their `with_associated` artifacts, and input files opened for reading through
`artifact_store.filesystem`. Any other read of the store makes it run every time. Set
`cacheable = False` when it reads anything outside the store.

Write files only under `artifact_store.files_root`, an empty directory for one run of the
step, and return an artifact that names each file to keep. Never write to another path in
the store. Curator parameters cannot contain credentials.

```python
from enum import StrEnum, auto
from typing import ClassVar

import polars as pl

from artisan.operations.base import OperationDefinition
from artisan.schemas import (
    ArtifactTypes,
    CuratorInput,
    InputSpec,
    OutputSpec,
    PassthroughResult,
)
from artisan.storage import ArtifactStore


class SimpleMerge(OperationDefinition):
    name = "simple_merge"
    runtime_defined_inputs: ClassVar[bool] = True
    independent_input_streams: ClassVar[bool] = True
    inputs: ClassVar[dict[str, InputSpec]] = {}

    class OutputRole(StrEnum):
        merged = auto()

    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.merged: OutputSpec(artifact_type=ArtifactTypes.ANY, required=False),
    }

    def execute_curator(
        self,
        inputs: CuratorInput,
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> PassthroughResult:
        merged = (
            pl.concat([frame.select("artifact_id") for frame in inputs.values()])
            if inputs
            else pl.DataFrame({"artifact_id": []})
        )
        return PassthroughResult(
            success=True,
            passthrough={"merged": merged["artifact_id"].to_list()},
        )
```

- **Associated inputs:** Declare `InputSpec(..., with_associated=("metric",))` and
  read captured membership via `inputs.associated_artifacts(artifact_id, "metric")`
  instead of querying ambient store associations.
- **Reserved metadata keys:** Never emit `timings`, `skip_reason`, `status`,
  `cancelled`, or `skipped` in result metadata.

## Configured creator calls (`CalledOperation`)

Use `CalledOperation` (`artisan.execution`) when a creator needs data-dependent
nested calls to creators or static `CompositeDefinition`s under one outer step
boundary:

```python
from artisan.execution import CalledOperation, run_operation
from artisan.operations.examples import ConfiguredGenerator, DataGenerator
from artisan.orchestration.runners import LocalRunner

selected = {"generator": CalledOperation(DataGenerator, params={"count": 1})}
runner = LocalRunner()
runner.prepare(ConfiguredGenerator, called_operations=selected)
```

Inside the parent operation, call `run_operation(selection_key="generator", params={"seed": seed})` (`definition` is optional when `selection_key` is passed, and callback contexts manage scratch directories automatically — do not manually construct a `work_dir` for callback calls; `work_dir` is only needed for standalone file-producing or command calls outside a callback). `run_operation` returns an `ArtifactResult` whose finalized outputs are in `result.artifacts[role]` (`dict[str, list[Artifact]]`).

- Command parents (including `run_function_as_command = True`) must set
  `calls_operations = True` so the parent worker opens a Unix-socket callback
  server (`ARTISAN_CALLBACK_*`).
- Worker-compatible callees run in-process on the parent worker and reject
  `CalledOperation.runner_resources` overrides. Foreign-environment callees run
  in isolated local child workers (`LocalRunner` native Pixi backend) or remote
  Modal `CallbackWorker` apps (`ModalRunner`, at most one distinct foreign tool
  environment on the parent and one per isolated callback entry) and accept
  `runner_resources` overrides.
- Static `CompositeDefinition` targets must bind all required composite params in
  `CalledOperation.params` (per-request `params` are rejected).
- Nesting depth is strictly 1: callees cannot declare `calls_operations = True`
  or bind `called_operations`.
- Pass the exact same `called_operations` mapping to `runner.prepare(...)` and
  `pipeline.run(...)` / `pipeline.submit(...)`.

## Application loading and operation discovery

Keep application root imports fast and expose operations through a plain-string
catalog:

```python
# my_app/_operations_catalog.py
OPERATION_MODULES: tuple[str, ...] = ("my_app.operations.scale_data",)

# my_app/__init__.py
from my_app import schemas as _schemas  # noqa: F401
from my_app._operations_catalog import (
    OPERATION_MODULES as __artisan_operations__,
)
```

- Keep `my_app/__init__.py` limited to artifact schema registrations and string
  exports; keep `my_app/operations/__init__.py` free of eager operation imports.
- Defer heavy or optional runtime libraries (`torch`, native toolkits, optional
  extras) inside phase methods or isolated command environments.
- Pass `application_modules=("my_app",)` to pipeline creation, resume, and
  preparation, or `--load-module my_app` to `artisan`.
- Verify discovery with:
  ```bash
  artisan op list --load-module my_app
  artisan op describe scale_data --load-module my_app --json
  ```
- Inspect installed contracts in Python with `artisan.registry.describe` or
  `inspect.getdoc(InputSpec)` / `inspect.getdoc(OutputSpec)`.
