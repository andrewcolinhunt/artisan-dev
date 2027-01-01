# Artifact Contracts and Examples

Use this reference alongside `SKILL.md` when designing, registering, serializing,
or verifying a custom `Artifact` type.

## Inspecting installed schemas without a source checkout

Inspect the installed public base classes and built-in models directly from the
active Python environment:

```python
import inspect

from artisan.schemas import (
    ArrayArtifact,
    Artifact,
    ArtifactTypeDef,
    CSVArtifact,
    FileRefArtifact,
    JsonContentMixin,
)

for cls in (
    Artifact,
    ArtifactTypeDef,
    CSVArtifact,
    ArrayArtifact,
    FileRefArtifact,
    JsonContentMixin,
):
    print(cls.__name__, inspect.getfile(cls))
```

Source inspection is only for understanding contracts; authoring code must import
from the public facades (`artisan.schemas`, `artisan.schemas.external_artifacts`,
`artisan.storage`, `artisan.registry`, and `artisan.utils`).

## Validated descriptors and custom row codecs

Include `artifact_id`, `origin_step_number`, `metadata`, and every durable domain
field in `POLARS_SCHEMA`. Keep runtime fields (`materialized_path`, embedded
source paths, external locators) out of `POLARS_SCHEMA`.

- Allow ID-only construction (`artifact_id` + `artifact_type` with content and
  descriptors set to `None`).
- Derive descriptors once in `draft()` and verify them against `content` inside
  `_validate_identity_descriptors()` when content is present.
- Inherit `finalize()` rather than writing to `artifact_id` directly. Override
  `_identity_payload()` only when identity is not defined by `self.content`
  (for example, metadata-only types).
- Inherit `to_row()` and `from_row()`. Override `_row_encoders()` and
  `_row_decoders()` only for structured fields stored as JSON strings, always
  merging `super()` so `metadata` encoding stays intact.

```python
from __future__ import annotations

import io
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any, ClassVar

import polars as pl
from pydantic import Field

from artisan.schemas import Artifact, ArtifactTypeDef, get_compound_extension
from artisan.utils import strip_extensions


class DataRecordArtifact(Artifact):
    """Embedded CSV artifact with validated size and column descriptors."""

    POLARS_SCHEMA: ClassVar[dict[str, type[pl.DataType]]] = {
        "artifact_id": pl.String,
        "origin_step_number": pl.Int32,
        "content": pl.Binary,
        "original_name": pl.String,
        "extension": pl.String,
        "size_bytes": pl.Int64,
        "columns": pl.String,
        "metadata": pl.String,
    }

    artifact_type: str = Field(default="data_record", frozen=True)
    content: bytes | None = None
    original_name: str | None = None
    extension: str | None = None
    size_bytes: int | None = Field(default=None, ge=0)
    columns: list[str] | None = None

    def _validate_identity_descriptors(self) -> None:
        if self.content is None:
            return
        if self.size_bytes != len(self.content):
            raise ValueError("size_bytes does not match content")
        header = pl.read_csv(io.BytesIO(self.content), n_rows=0).columns
        if self.columns != header:
            raise ValueError("columns do not match content header")

    def _row_encoders(self) -> dict[str, Callable[[], Any]]:
        return {
            **super()._row_encoders(),
            "columns": lambda: (
                json.dumps(self.columns) if self.columns is not None else None
            ),
        }

    @classmethod
    def _row_decoders(cls) -> dict[str, Callable[[Any], Any]]:
        return {
            **super()._row_decoders(),
            "columns": lambda raw: json.loads(raw) if raw is not None else None,
        }

    def _materialize_content(self, directory: str, *, fs: Any = None) -> str:
        if self.content is None:
            raise ValueError("Cannot materialize: artifact not hydrated")
        if self.artifact_id is None:
            raise ValueError("Cannot materialize: artifact not finalized")
        path = Path(directory) / f"{self.artifact_id}{self.extension or '.csv'}"
        path.write_bytes(self.content)
        self.materialized_path = str(path)
        return str(path)

    @classmethod
    def draft(
        cls,
        content: bytes,
        original_name: str,
        step_number: int | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> DataRecordArtifact:
        header = pl.read_csv(io.BytesIO(content), n_rows=0).columns
        return cls(
            origin_step_number=step_number,
            content=content,
            original_name=strip_extensions(original_name),
            extension=get_compound_extension(original_name),
            size_bytes=len(content),
            columns=header,
            metadata=metadata or {},
        )


class DataRecordTypeDef(ArtifactTypeDef):
    """Register the data_record type when imported."""

    key = "data_record"
    table_path = "artifacts/data_records"
    model = DataRecordArtifact
    required_references = None
```

## Structured-column embedded artifacts (no `content: bytes`)

When an embedded artifact stores typed domain columns instead of a `content: bytes` blob:

- Override `_identity_payload()` to return `None` whenever required semantic fields are unset. `Artifact.is_hydrated` delegates directly to `self._identity_payload() is not None`, so ID-only references automatically report `is_hydrated == False`.
- Normalize floats deterministically (reject non-finite values, normalize `-0.0` to `0.0`) and serialize with `json.dumps(..., sort_keys=True, separators=(",", ":"), allow_nan=False)`.
- Guard `_row_decoders()` with `if raw is not None` (not `if raw`) so empty JSON values are not coerced to `None`.
- `original_name` is optional and may default to `None` when the domain record has no filename.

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

## Identity, hydration, and reference rules

- **Identity envelope:** `finalize()` hashes the concrete `artifact_type`,
  `_identity_payload()`, `original_name`, `extension` (when declared), and
  `metadata`. `origin_step_number` is protected occurrence metadata and does not
  change `artifact_id`.
- **Immutability:** After finalization, all durable fields are protected against
  direct assignment and nested container mutation. Only `materialized_path` and
  explicitly declared `LOCATOR_FIELDS` on externally backed types remain
  mutable.
- **Required references:** Set `required_references = None` for self-contained
  types. Subclasses of `ArrayArtifact` use
  `required_references = staticmethod(resolve_array_references)` (or a stricter
  domain resolver) so upstream `subject_id` bindings resolve to exact
  occurrences.
- **Schema evolution:** Stores enforce exact Delta table schemas; create a fresh
  store root when introducing a new type or modifying `POLARS_SCHEMA`.

## Loading application types in every process

Export custom artifact models and `ArtifactTypeDef` subclasses from the
application package's lightweight root or schemas module without eagerly
importing operation modules:

- Pass `application_modules=("my_application",)` to `PipelineManager.create`,
  `PipelineManager.resume`, and runner `prepare()` calls (or set
  `ARTISAN_LOAD_MODULES`).
- In standalone readers, call `bootstrap_applications(("my_application",))` from
  `artisan.registry` before opening `ArtifactStore`, or pass
  `--load-module my_application` to `artisan`.
- Expose operation modules separately as plain strings in
  `__artisan_operations__` so workers and store readers register artifact types
  without importing heavy runtime dependencies.
- To load a local pure-Python artifact package into prepared pipeline workers
  without mutating the base environment or duplicating `pixi.lock`, layer it via
  `Environment.from_pixi(base_manifest, name="default", extra_packages=(pkg_dir,))`.

## Externally backed carriers and publication hygiene

| Pattern | Flag / Base | Storage & behavior |
| --- | --- | --- |
| External read-only installation | `EXTERNAL_REFERENCE = True` (`ExternalFilesArtifact`, `ModelWeightsArtifact` in `artisan.schemas.external_artifacts`) | Stores a canonical `ExternalFilesDescriptor`; bytes stay in an external mount (`external_root`) and are never copied to `files_root` or materialized via `_materialize_content()`. |
| Store-managed carrier | `EXTERNALLY_BACKED = True` (`FileRefArtifact`, `AppendableArtifact` in `artisan.schemas`) | Locator lives in exactly one field listed in `LOCATOR_FIELDS` (excluded from `POLARS_SCHEMA` and identity). Generated `FileRefArtifact` files written under `files_dir` are relocated to `files_root`. |

Custom externally backed models must:

- Implement or inherit bounded streaming `verify_external_content()` and
  `_materialize_content(directory, *, fs=None)` that check both digest and byte
  count and reject mutated bytes.
- Never store credentials, temporary capability URLs, host/container scratch
  paths, or `Path.resolve()`/`os.path.realpath()` mount aliases in durable
  locators or metadata.
- Keep operational logs and runtime telemetry out of scientific artifacts and
  `FileRefArtifact` carriers. `PublicationExport` omits `_artisan/diagnostics/`
  and treats scientific artifacts as immutable protected evidence: any requested
  redacted path found inside scientific bytes or metadata causes
  `export_publication(..., redact=...)` to fail with `ValueError`, while
  compressed archives bypass raw-byte redaction scans and must therefore
  normalize member ordering and timestamps and exclude operational paths.
