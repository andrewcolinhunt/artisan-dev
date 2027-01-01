# Create a New Artifact Type

Define a custom artifact model and register it from your application package.
Artisan can then persist, materialize, and track instances of that type.
Before introducing a custom type, confirm whether a built-in type fits —
for example, `MetricArtifact` for small scalar/JSON scorebags, or
`ArrayArtifact` (used directly or subclassed for a dedicated Delta table with
`required_references = staticmethod(resolve_array_references)`) for typed dense
or sparse n-body arrays aligned to entity axes.

**Prerequisites:** [Artifacts and Content Addressing](../concepts/artifacts-and-content-addressing.md) (draft/finalize lifecycle, content addressing), familiarity with Pydantic models.

For coding-agent assistance, use the bundled `skills/artifact-write/SKILL.md`;
see [skill discovery](../getting-started/using-coding-agents.md#how-skills-are-discovered)
for setup.

---

## Minimal working example

This `DataRecordArtifact` stores CSV content with validated size and row-count
descriptors. Save the model and its registration in an importable package:

```python
# src/my_project/artifacts/data_record.py
"""Data record artifact schema."""

from __future__ import annotations

import io
import os
from typing import Any, ClassVar

import polars as pl
from pydantic import Field

from artisan.schemas import Artifact, ArtifactTypeDef, get_compound_extension
from artisan.utils import strip_extensions


class DataRecordArtifact(Artifact):
    """Data record artifact for CSV sample data."""

    POLARS_SCHEMA: ClassVar[dict[str, type[pl.DataType]]] = {
        "artifact_id": pl.String,
        "origin_step_number": pl.Int32,
        "content": pl.Binary,
        "original_name": pl.String,
        "extension": pl.String,
        "size_bytes": pl.Int64,
        "record_count": pl.Int64,
        "metadata": pl.String,
    }

    artifact_type: str = Field(default="data_record", frozen=True)
    content: bytes | None = Field(default=None)
    original_name: str | None = Field(default=None)
    extension: str | None = Field(default=None)
    size_bytes: int | None = Field(default=None, ge=0)
    record_count: int | None = Field(default=None, ge=0)

    def _validate_identity_descriptors(self) -> None:
        if self.content is None:
            return
        if self.size_bytes != len(self.content):
            raise ValueError("size_bytes does not match content")
        if self.record_count != pl.read_csv(io.BytesIO(self.content)).height:
            raise ValueError("record_count does not match content")

    def _materialize_content(self, directory: str, *, fs: Any = None) -> str:
        if self.content is None:
            raise ValueError("Cannot materialize: artifact not hydrated")
        if self.artifact_id is None:
            raise ValueError("Cannot materialize: artifact not finalized")
        filename = f"{self.artifact_id}{self.extension or '.csv'}"
        path = os.path.join(directory, filename)
        with open(path, "wb") as f:
            f.write(self.content)
        self.materialized_path = path
        return path

    @classmethod
    def draft(
        cls,
        content: bytes,
        original_name: str,
        step_number: int,
        record_count: int | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> DataRecordArtifact:
        return cls(
            artifact_id=None,
            origin_step_number=step_number,
            content=content,
            original_name=strip_extensions(original_name),
            extension=get_compound_extension(original_name),
            size_bytes=len(content),
            record_count=(
                record_count
                if record_count is not None
                else pl.read_csv(io.BytesIO(content)).height
            ),
            metadata=metadata or {},
        )


class DataRecordTypeDef(ArtifactTypeDef):
    key = "data_record"
    table_path = "artifacts/data_records"
    model = DataRecordArtifact
    required_references = None
```

The package must be installed in each environment that reads or executes this
type. [Load its definitions](#load-the-type-in-every-process) before opening a
store.

---

## Create the artifact model

Subclass `Artifact` in your application package and provide these members:

| Member | Kind | Purpose |
|--------|------|---------|
| `POLARS_SCHEMA` | `ClassVar` | Column names and Polars types for the Delta Lake table |
| `artifact_type` | field | String discriminator with `frozen=True` |
| `draft()` | classmethod | Create a mutable artifact with `artifact_id=None` |
| `_materialize_content()` | method | Write content to disk, return the path string |
| `_validate_identity_descriptors()` | method | Validate durable fields derived from canonical content, when present |

The base class supplies IDs, origin metadata, serialization, finalization, and
materialization state. Do not redeclare its fields; consult
[Python API lookup](../reference/python-api.md) for their definitions. Include
durable fields in `POLARS_SCHEMA`, leaving runtime paths out. Pydantic rejects
undeclared fields, including misspelled custom descriptors.

### Set the artifact type

```python
artifact_type: str = Field(default="data_record", frozen=True)
```

Choose a unique string; `frozen=True` prevents changes after creation. Built-in
types use `ArtifactTypes` constants; custom types can use plain strings.

`ArtifactTypes.ANY` is valid only in specs, never on concrete artifacts.

### Define the Polars schema

Every column written by `to_row()` must appear here. Include `artifact_id`,
`origin_step_number`, `metadata`, and every durable domain field. Runtime fields such as
`materialized_path` and source paths for embedded artifacts do not belong in
the content table.

Use scalar columns supported by Delta Lake. Encode structured fields as JSON
strings, as the built-in types do.

You can add a type to an existing store. Opening the store for reading treats
the new type as having no artifacts, and the next pipeline or step creates its
table. Stores enforce their registered table schemas, and registration does not
migrate stored rows. To change the columns of a type that a store already holds,
define the changed type with a new `key` and `table_path`.

The model must also allow an ID-only reference without content or descriptors.
Keep those fields optional and validate their consistency only when content is
present, as `_validate_identity_descriptors()` does above.

### Implement draft

The complete `draft()` above fills every descriptor that finalization validates:
`size_bytes` comes from the payload length, and `record_count` comes from parsing
the CSV. Keep this computation in one constructor so callers cannot accidentally
omit a required descriptor. A supplied `record_count` is checked against content
at finalization.

Use `strip_extensions()` and `get_compound_extension()` to retain the base name
and compound extension separately.

### Understand finalize (base class)

Inherit `Artifact.finalize()`. It:

- Checks saved identity and returns `self` when already finalized
- Validates content-derived descriptor fields
- Calls `_identity_payload()` to get the type-owned canonical bytes
- Hashes a length-framed envelope containing the concrete artifact type,
  canonical payload, and common semantic identity metadata (`original_name`,
  `extension` when declared, and `metadata`)
- Sets the 32-character `artifact_id` and snapshots protected state

The default `_identity_payload()` returns `getattr(self, "content", None)`, so
types with a `content: bytes | None` field need no override. For types whose
identity comes from descriptors, override `_identity_payload()`; see
[Metadata-only types](#metadata-only-types-no-embedded-content).

After finalization, all durable fields are protected. Direct assignment fails,
and `to_row()`, verification, and materialization also detect mutation inside
nested dictionaries or lists. Only `materialized_path` and a locator explicitly
declared by an externally backed type remain mutable.

### Serialization is automatic

Inherit `to_row()` and `from_row()`. They map `POLARS_SCHEMA` columns to
same-named fields and JSON-encode `metadata`. `DataRecordArtifact` needs no
custom serialization.

Override `_row_encoders()` / `_row_decoders()` only for columns whose stored
form differs from the raw field value, such as a `list` field stored as a JSON
string. Call `super()` so the base `metadata` handling stays in place.
`CSVArtifact` does this for its `columns` field:

```python
def _row_encoders(self) -> dict[str, Callable[[], Any]]:
    return {
        **super()._row_encoders(),
        "columns": lambda: json.dumps(self.columns)
        if self.columns is not None
        else None,
    }

@classmethod
def _row_decoders(cls) -> dict[str, Callable[[Any], Any]]:
    return {
        **super()._row_decoders(),
        "columns": lambda raw: json.loads(raw) if raw is not None else None,
    }
```

Use `if raw is not None` rather than `if raw` in custom decoders so empty or
falsy JSON values are preserved instead of turning into `None`.

### Implement _materialize_content

Implement `_materialize_content()` as in the complete example: write content to
the supplied directory, set `materialized_path`, and return that path.

Use the finalized artifact ID as the filename so distinct artifacts with the
same original name can share a directory without overwriting each other.

The `fs` parameter is an optional fsspec filesystem for reading externally backed
content through scoped or virtual local filesystems (such as `PublicationExport`).
Artifacts that hold their content in memory accept it for signature parity and
ignore it, as this example does.

The base `materialize_to()` rejects format conversion and calls
`_materialize_content()`. Override it only for additional behavior; for example,
`ExecutionConfigArtifact` resolves
`{"$artifact": id}` reference patterns into filesystem paths before writing.

---

## Register the type definition

Add an `ArtifactTypeDef` subclass in your application package, beside the
model or in a package registration module. Set `required_references = None`
for self-contained types such as `DataRecordArtifact`. If the artifact's content
requires other artifacts to remain usable, provide a resolver that returns their
exact occurrences. Find each one by ID with `context.referent(artifact_id)`,
which prefers a direct parent and returns `None` if the ID is missing or
ambiguous. Going through `context.artifacts` reads the content of every artifact
in the result. Artisan requires this policy when it admits artifacts for
execution. See [semantic references](../concepts/provenance-system.md) for how
these dependencies relate to lineage.

Importing the class:

- Validates that `key`, `table_path`, and `model` are set
- Requires the model to subclass `Artifact` and its concrete default
  `artifact_type` to equal `key`
- Rejects `ArtifactTypes.ANY`, duplicate keys, duplicate table paths, and
  framework-reserved table paths
- For external types, validates one real relation-backed locator plus explicit
  verification and materialization hooks
- Registers `"data_record"` as `ArtifactTypes.DATA_RECORD`

Invalid definitions raise `TypeError` or `ValueError` during import.

---

## Update exports

Add the new model to the package `__init__.py`:

```python
# src/my_project/artifacts/__init__.py
from my_project.artifacts.data_record import DataRecordArtifact

__all__ = [
    # ... existing exports
    "DataRecordArtifact",
]
```

Keep the definition beside the model so importing the model registers its type.
If you use a separate registration module, import that too.

(load-the-type-in-every-process)=
## Load the type in every process

Use an application root or schema module that imports your artifact type
definitions without eagerly importing operation modules. Pass that installed
module to the pipeline. Use absolute local storage paths so workers can find
the same store from their own working directories.

```python
from pathlib import Path

from artisan.orchestration import PipelineManager

root = Path("custom_types").resolve()
pipeline = PipelineManager.create(
    name="custom_types",
    delta_root=str(root / "delta"),
    staging_root=str(root / "staging"),
    application_modules=("my_project.artifacts",),
)
```

Pipeline startup and fresh workers load the modules declared in
`application_modules` via `bootstrap_applications()`, registering artifact
types while keeping startup lightweight. Expose your package's operations
separately as plain-string module paths in `__artisan_operations__` for
`artisan.registry.discover()` rather than importing them eagerly; see
[Make the operation discoverable](writing-creator-operations.md#make-the-operation-discoverable).
An import in the driver script alone does not configure a fresh worker.

For standalone reads, bootstrap the module before opening the store:

```python
from artisan.registry import bootstrap_applications
from artisan.storage import ArtifactStore

bootstrap_applications(("my_project.artifacts",))
store = ArtifactStore("custom_types/delta")
```

Only load modules you trust: loading runs their Python code. A process that has
not loaded a type can still list runs, trace lineage, read other types and add
new results. Reading an artifact of the missing type, resuming a run that wrote
one, and repairing the store fail with an error that asks for its module. See
[application loading](configuring-execution.md#load-application-definitions-in-every-process)
for configuration and CLI commands.

---

## Write tests

Cover these scenarios:

```python
# tests/my_project/artifacts/test_data_record.py
import os

from artisan.schemas import ArtifactTypeDef
from my_project.artifacts import DataRecordArtifact


SAMPLE_CSV = b"id,value\n1,hello\n2,world\n"


def test_draft_populates_fields():
    artifact = DataRecordArtifact.draft(
        content=SAMPLE_CSV,
        original_name="test.csv",
        step_number=1,
        record_count=2,
    )
    assert artifact.is_draft
    assert artifact.artifact_id is None
    assert artifact.original_name == "test"
    assert artifact.extension == ".csv"
    assert artifact.size_bytes == len(SAMPLE_CSV)
    assert artifact.record_count == 2


def test_finalize_computes_artifact_id():
    artifact = DataRecordArtifact.draft(
        content=SAMPLE_CSV, original_name="test.csv", step_number=1,
    ).finalize()
    assert artifact.is_finalized
    assert len(artifact.artifact_id) == 32


def test_finalize_is_idempotent():
    artifact = DataRecordArtifact.draft(
        content=SAMPLE_CSV, original_name="test.csv", step_number=1,
    ).finalize()
    first_id = artifact.artifact_id
    artifact.finalize()
    assert artifact.artifact_id == first_id


def test_materialize_writes_file(tmp_path):
    artifact = DataRecordArtifact.draft(
        content=SAMPLE_CSV, original_name="test.csv", step_number=1,
    ).finalize()
    path = artifact.materialize_to(str(tmp_path))
    assert os.path.exists(path)
    assert os.path.basename(path) == f"{artifact.artifact_id}.csv"
    with open(path, "rb") as f:
        assert f.read() == SAMPLE_CSV


def test_round_trip_serialization():
    artifact = DataRecordArtifact.draft(
        content=SAMPLE_CSV,
        original_name="test.csv",
        step_number=1,
        record_count=2,
        metadata={"source": "test"},
    ).finalize()

    restored = DataRecordArtifact.from_row(artifact.to_row())

    assert restored.artifact_id == artifact.artifact_id
    assert restored.content == artifact.content
    assert restored.record_count == artifact.record_count
    assert restored.metadata == {"source": "test"}


def test_type_registered():
    type_def = ArtifactTypeDef.get("data_record")
    assert type_def.key == "data_record"
    assert type_def.table_path == "artifacts/data_records"
    assert type_def.model is DataRecordArtifact
    assert type_def.reference_policy() is None
```

---

## Common patterns

### Type-specific metadata fields

Put structured properties in dedicated model fields, not in the generic
`metadata` dict. This makes them queryable in the Delta Lake table.

```python
# Good: dedicated field, appears as a Parquet column
record_count: int | None = Field(default=None, ge=0)

# Avoid: buried in metadata, requires JSON parsing to query
metadata={"record_count": 42}
```

### Using JsonContentMixin for JSON-based artifacts

Use `JsonContentMixin` for JSON content, as `MetricArtifact` and
`ExecutionConfigArtifact` do. This fragment shows the JSON-specific parts;
supply the type declaration, schema, registration, and materialization method
as in the complete example:

```python
import json

from artisan.schemas import JsonContentMixin

class MyJsonArtifact(JsonContentMixin, Artifact):
    """Artifact storing JSON-encoded data."""

    content: bytes | None = Field(default=None)
    # ... other fields

    @classmethod
    def draft(cls, content: dict[str, Any]) -> MyJsonArtifact:
        encoded = json.dumps(content, sort_keys=True).encode("utf-8")
        return cls(artifact_id=None, content=encoded)
```

After drafting or loading, access parsed values with `artifact.values` instead
of manually decoding `artifact.content`. Each access decodes the content again;
changing the returned value does not change the artifact's content. It raises
`ValueError` if the artifact is not hydrated.

List `JsonContentMixin` before `Artifact` so its methods take precedence.

### Structured-column embedded types (no `content: bytes`)

If an embedded artifact stores structured domain columns directly instead of a
`content: bytes` blob, override `_identity_payload()` to return canonical bytes
when required semantic fields are populated and `None` when they are unset.
`Artifact.is_hydrated` delegates to `self._identity_payload() is not None`, so
ID-only references automatically report `is_hydrated == False`. Normalize floats
deterministically (reject `NaN`/`Inf` with `allow_nan=False` and normalize
`-0.0` to `0.0`), check `if raw is not None` in `_row_decoders()`, and leave
`original_name` optional (`None` by default) when records have no filename:

```python
from __future__ import annotations

import json
import math
from collections.abc import Callable
from pathlib import Path
from typing import Any, ClassVar

import polars as pl
from pydantic import Field

from artisan.schemas import Artifact, ArtifactTypeDef


class ScoreCardArtifact(Artifact):
    """Structured embedded artifact without a raw content: bytes column."""

    POLARS_SCHEMA: ClassVar[dict[str, type[pl.DataType]]] = {
        "artifact_id": pl.String,
        "origin_step_number": pl.Int32,
        "score": pl.Float64,
        "tags": pl.String,
        "original_name": pl.String,
        "metadata": pl.String,
    }

    artifact_type: str = Field(default="score_card", frozen=True)
    score: float | None = None
    tags: list[str] | None = None
    original_name: str | None = None

    def _identity_payload(self) -> bytes | None:
        if self.score is None or self.tags is None:
            return None
        if not math.isfinite(self.score):
            raise ValueError("score must be finite")
        normalized_score = 0.0 if self.score == 0.0 else float(self.score)
        return json.dumps(
            {"score": normalized_score, "tags": self.tags},
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")

    def _row_encoders(self) -> dict[str, Callable[[], Any]]:
        return {
            **super()._row_encoders(),
            "tags": lambda: json.dumps(self.tags) if self.tags is not None else None,
        }

    @classmethod
    def _row_decoders(cls) -> dict[str, Callable[[Any], Any]]:
        return {
            **super()._row_decoders(),
            "tags": lambda raw: json.loads(raw) if raw is not None else None,
        }

    def _materialize_content(self, directory: str, *, fs: Any = None) -> str:
        if not self.is_hydrated:
            raise ValueError("Cannot materialize: artifact not hydrated")
        if self.artifact_id is None:
            raise ValueError("Cannot materialize: artifact not finalized")
        path = Path(directory) / f"{self.artifact_id}.json"
        path.write_text(
            json.dumps(
                {"score": self.score, "tags": self.tags},
                sort_keys=True,
                allow_nan=False,
            )
        )
        self.materialized_path = str(path)
        return str(path)

    @classmethod
    def draft(
        cls,
        *,
        score: float,
        tags: list[str],
        step_number: int | None = None,
        original_name: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ScoreCardArtifact:
        return cls(
            origin_step_number=step_number,
            score=score,
            tags=tags,
            original_name=original_name,
            metadata=metadata or {},
        )


class ScoreCardTypeDef(ArtifactTypeDef):
    key = "score_card"
    table_path = "artifacts/score_cards"
    model = ScoreCardArtifact
    required_references = None
```

(metadata-only-types-no-embedded-content)=
### Metadata-only types (no embedded content)

Use the built-in `FileRefArtifact` for a complete external file of any size,
whether it is an existing input or a generated output. `AppendableArtifact`
addresses individual records in a shared JSONL file. Create another external
type only when its content semantics need a different contract. External
identity must describe the verified bytes without including their location:

```python
import json

EXTERNALLY_BACKED: ClassVar[bool] = True
LOCATOR_FIELDS: ClassVar[frozenset[str]] = frozenset({"path"})

def _identity_payload(self) -> bytes | None:
    if self.content_hash is None or self.size_bytes is None:
        return None
    return json.dumps(
        {"content_hash": self.content_hash, "size_bytes": self.size_bytes},
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
```

An externally backed type declares exactly one locator in `LOCATOR_FIELDS`. That
locator must be a model field. Exclude it from `POLARS_SCHEMA` and
`_identity_payload()`. Locations are stored separately in
`artifacts/locations`, so the same verified bytes retain one ID after relocation
or consolidation. An external type must also implement
`verify_external_content()` and `_materialize_content()` using bounded,
digest-and-size-checked reads. You do not override `finalize()` itself.

### Domain-layer types

Keep domain types outside `artisan` in a separate application package. Load its
registration module in workers and inspection processes through
[application loading](#load-the-type-in-every-process).

### Placing the type definition

Keep application definitions in the application package. Two layouts work:

- **In the model file** (like `CSVArtifact` does): keeps model and
  registration together. Preferred for domain-layer types.
- **In a registration module:** imports and registers the package's types in
  one place.

---

## Common pitfalls

| Problem | Cause | Fix |
|---------|-------|-----|
| `TypeError` at import time | Model is not an `Artifact`, or an external type lacks a valid locator, verifier, or materializer | Implement the required artifact contract |
| `ValueError: Duplicate artifact type key` | Two `ArtifactTypeDef` subclasses share the same `key` | Use a unique key string |
| `ApplicationRegistrationError` for an unknown artifact type | Type definition was never registered | Load the application module that imports the definition |
| Data loss in round-trip | `to_row()` and `from_row()` are out of sync | Test with `from_row(artifact.to_row())` and compare all fields |
| Non-deterministic artifact IDs | Type payload encoding is not canonical | Use deterministic UTF-8 JSON with sorted keys for structured identity payloads |
| `POLARS_SCHEMA` mismatch | Schema columns don't match `to_row()` keys | Keep schema and `to_row()` in sync -- same keys, same order |
| `ValidationError: extra fields not permitted` | Field name typo in `from_row()` or `draft()` | The base class uses `ConfigDict(extra="forbid")` -- check field names match the model |
| `ValueError` on `artifact_type` | Used `ArtifactTypes.ANY` as a default | `ANY` is a spec-only sentinel; use a concrete type string |

---

## Verify

Confirm your type is registered:

```python
from artisan.schemas import ArtifactTypeDef, ArtifactTypes
from my_project.artifacts import DataRecordArtifact

type_def = ArtifactTypeDef.get("data_record")
assert type_def.model is DataRecordArtifact
assert "data_record" in ArtifactTypes
```

Run the tests:

```bash
pixi run -e dev test-unit -k test_data_record
```

Also run a local pipeline with a fresh store and a creator that emits the type.
Then open the store from a separate Python process with the same application
module loaded. Check that ID-only reads return your model without content,
hydrated reads restore every field, and materialization writes the original
bytes. Unit tests of `to_row()` alone do not exercise worker registration or
stored schemas.

---

## Files changed summary

| File | Change |
|------|--------|
| `src/.../artifact/data_record.py` | **New:** model class + type definition |
| `src/.../artifact/__init__.py` | Add `DataRecordArtifact` to exports |
| `tests/.../test_data_record.py` | **New:** unit tests |

---

## Cross-references

- [Artifacts and Content Addressing](../concepts/artifacts-and-content-addressing.md) -- artifact identity, draft/finalize lifecycle, hydration
- [Storage and Delta Lake](../concepts/storage-and-delta-lake.md) -- how artifact tables are persisted
- [Writing Creator Operations](writing-creator-operations.md) -- using artifacts in operation postprocess
