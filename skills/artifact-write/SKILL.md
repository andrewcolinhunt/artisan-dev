---
name: artifact-write
description: Write, scaffold, or review a custom Artisan artifact type, including its Artifact model, ArtifactTypeDef registration, persistence schema, and lifecycle tests. Use when adding or changing a domain artifact type; ordinary operation outputs using existing artifact types do not require this skill.
---

# Write an Artisan artifact type

Preserve the requested domain package and representation. First check whether
an existing artifact type fits; a new file extension alone does not require a
new type:

- Use **`MetricArtifact`** for lightweight scalar metrics and small JSON
  scorebags (`dict[str, Any]`).
- Use **`ArrayArtifact`** (via `ArrayArtifact.draft_dense(...)` or
  `ArrayArtifact.draft_sparse(...)` and `ArrayAxis`) for typed dense or sparse
  n-body arrays aligned with entity axes, native `null` vs. `NaN`, ordered
  categories (`Enum`), or optional upstream `subject_id` bindings. Keep only
  compact per-element descriptors in `ArrayAxis.coords`, and emit separate
  `ArrayArtifact`s rather than packing large arrays into `coords`.
- Define a **custom `Artifact`** — or subclass `ArrayArtifact` with its own
  `ArtifactTypeDef` (`required_references = staticmethod(resolve_array_references)`
  or stricter domain policy) when an array representation needs a dedicated
  Delta table and type key — when the domain semantics need specialized
  structure, validation, or independent persistence.

## Find the current contract

Read [contracts and examples](references/contracts-and-examples.md) for the
complete descriptor-validation, row-codec, application-loading, and
external-carrier reference.

Inspect the installed base classes and built-in models directly in the active
Python environment instead of assuming a source checkout:

```bash
python -c "import inspect; from artisan.schemas import Artifact, ArtifactTypeDef, CSVArtifact, ArrayArtifact, FileRefArtifact; print('\n'.join(f'{c.__name__}: {inspect.getfile(c)}' for c in (Artifact, ArtifactTypeDef, CSVArtifact, ArrayArtifact, FileRefArtifact)))"
```

Also inspect the downstream package's existing models and exports. Source
inspection does not make internal helpers public: authoring imports come from
`artisan.schemas`, `artisan.schemas.external_artifacts`, `artisan.storage`,
`artisan.registry`, and `artisan.utils`, as applicable.

## Authoring decisions

- **Registration and workers:** Keep the model and its `ArtifactTypeDef` in the
  domain package. Give them a unique, matching type key and frozen
  `artifact_type` default, plus an `artifacts/<unique_name>` table path.
  Registration happens on import; no enum edit or manual registry mutation is
  needed. Export the model through the application's lightweight root or schemas
  registration module loaded by `application_modules` on pipeline creation or
  resume and by `artisan.registry.bootstrap_applications` in standalone readers,
  without eagerly importing operations. List operation modules separately as
  plain strings in `__artisan_operations__` so store readers and workers can
  load artifact types without importing heavy operation dependencies.
  To load a local pure-Python custom artifact package into pipeline workers
  without mutating the base environment or `pixi.lock`, layer it with
  `Environment.from_pixi(..., extra_packages=(pkg_dir,))`.
  Workers, inspection, repair, and replay need these trusted definitions (see
  [contracts and examples](references/contracts-and-examples.md)).
- **Reference state:** Construction with only `artifact_id` and `artifact_type`
  must work. Content, names, descriptors, and locators normally default to
  `None`; the draft factory supplies hydrated values. Validators must accept
  legitimate ID-only references.
- **Persisted fields:** `POLARS_SCHEMA` includes `artifact_id`,
  `origin_step_number`, `metadata`, and every durable domain field. The registry's
  table association supplies the type discriminator. Exclude `materialized_path`,
  embedded source paths, and external locators from content rows.
- **Physical schema:** Follow built-ins: `pl.String` for IDs, names, and
  JSON-encoded metadata; `pl.Int32` for origin steps; `pl.Binary` for content;
  `pl.Int64` for byte sizes. Use supported scalar columns for other fields.
  Encode structured fields as JSON strings instead of nested List/Struct
  columns. Stores enforce exact schemas. An existing store accepts a new
  type; to change the columns of a type it already holds, use a new `key` and
  `table_path`.
- **Drafts and identity:** A factory accepts payload, name where applicable,
  and step number, derives descriptors, and returns an unfinalized `cls`.
  Operations choose names and declare exact parents, then return drafts for finalization.
  Inherit `finalize()`; never assign an ID or hash directly into `artifact_id`.
  Embedded `content` bytes use the default `_identity_payload()`. Structured
  embedded types without a `content: bytes` field must override
  `_identity_payload()` to return canonical bytes when hydrated and `None` when
  required fields are unset (`is_hydrated` delegates to
  `_identity_payload() is not None`); see
  [contracts and examples](references/contracts-and-examples.md). Additional
  independently meaningful fields must enter a deterministic type-owned
  payload. Validate content-derived fields in `_validate_identity_descriptors()`.
  The framework adds the concrete type, declared name/extension, and metadata
  to identity; `origin_step_number` is protected occurrence information and
  does not affect identity. Keep serialized payloads and semantic metadata
  deterministic and portable: exclude wall-clock timestamps, archive member
  `mtime`s, OS usernames, host or container scratch paths, and resolved mount
  targets (never call `Path.resolve()` or `os.path.realpath()` on
  `external_root`).
- **JSON and rows:** Domain-owned JSON encoding must define accepted values and
  deterministic key ordering. `JsonContentMixin` from `artisan.schemas` adds
  freshly decoded `values` on each access; it does not canonicalize encoding.
  Inherit `to_row()` and `from_row()`. Extend `_row_encoders()` / `_row_decoders()` only for needed
  conversions, merging `super()` to preserve metadata handling.
- **Materialization and mutation:** Implement
  `_materialize_content(directory, *, fs=None)` for the representation. Embedded
  types require content and a finalized ID, write an ID-based filename, set
  only `materialized_path`, and return the path. Finish metadata, names, and
  descriptors before finalizing. Durable fields then become immutable; create
  another draft to change them. Hydrate references before serialization or
  materialization.

## Compact embedded example

Adapt the names and payload validation to the domain. This complete model uses
the framework's identity and row conversion without additional hooks:

```python
from __future__ import annotations

from pathlib import Path
from typing import Any, ClassVar, Self

import polars as pl
from pydantic import Field

from artisan.schemas import Artifact, ArtifactTypeDef, get_compound_extension
from artisan.utils import strip_extensions


class BinaryArtifact(Artifact):
    """Embedded binary content with an original filename."""

    POLARS_SCHEMA: ClassVar[dict[str, type[pl.DataType]]] = {
        "artifact_id": pl.String,
        "origin_step_number": pl.Int32,
        "content": pl.Binary,
        "original_name": pl.String,
        "extension": pl.String,
        "metadata": pl.String,
    }

    artifact_type: str = Field(default="domain_binary", frozen=True)
    content: bytes | None = None
    original_name: str | None = None
    extension: str | None = None

    @classmethod
    def draft(
        cls,
        content: bytes,
        original_name: str,
        step_number: int | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Self:
        """Create a mutable draft from bytes and a filename."""
        return cls(
            content=content,
            original_name=strip_extensions(original_name),
            extension=get_compound_extension(original_name),
            origin_step_number=step_number,
            metadata=metadata or {},
        )

    def _materialize_content(self, directory: str, *, fs: Any = None) -> str:
        """Write finalized bytes to an ID-based filename."""
        if self.content is None:
            raise ValueError("Cannot materialize: artifact not hydrated")
        if self.artifact_id is None:
            raise ValueError("Cannot materialize: artifact not finalized")
        path = Path(directory) / f"{self.artifact_id}{self.extension or ''}"
        path.write_bytes(self.content)
        self.materialized_path = str(path)
        return str(path)


class BinaryTypeDef(ArtifactTypeDef):
    """Register the domain binary model when this module is imported."""

    key = "domain_binary"
    table_path = "artifacts/domain_binaries"
    model = BinaryArtifact
    required_references = None
```

Declare `required_references = None` when the content is self-contained. For
content that depends on other artifacts, supply a resolver for their exact
occurrences. Admission requires an explicit policy.

Keep optional descriptors out until the domain needs them. If adding a byte
count, for example, derive it in `draft()`, persist it, and validate it against
`len(content)` in `_validate_identity_descriptors()` when content is present.

## Externally backed types and external references

Distinguish two external-data patterns before adding a custom model:

- **`EXTERNAL_REFERENCE = True` (externally owned installations):** Use
  `ExternalFilesArtifact` or `ModelWeightsArtifact` from
  `artisan.schemas.external_artifacts` (registered explicitly via
  `application_modules`, not on ordinary `artisan.schemas` import) for large
  read-only datasets or pinned model checkpoints that stay in an external
  installation. They are ordinary artifacts holding a canonical
  `ExternalFilesDescriptor` (plus `model_family` on `ModelWeightsArtifact`),
  accessed through `external_root` without copying bytes into `files_root` or
  supporting `_materialize_content()` or `read_content()`.
- **`EXTERNALLY_BACKED = True` (store-managed carriers):** Use `FileRefArtifact`
  from `artisan.schemas` for a complete external file of any size (both existing
  inputs and generated outputs), or `AppendableArtifact` for independently
  addressed JSONL records in a shared file.

Write generated `FileRefArtifact` files under the operation's `files_dir` so the
creator lifecycle relocates them to `files_root` and updates `path`. Other
external locators stay where they are. Inspect `FileRefArtifact` in the active
environment (`inspect.getfile(FileRefArtifact)`) and review
[contracts and examples](references/contracts-and-examples.md) before
introducing a domain-specific external type or subclass.

FileRef hydration streams integrity verification without caching all bytes.
Materialization streams to an artifact-ID subdirectory while preserving the
source basename; use its returned path. Only `read_content()` loads and caches
the complete file in memory.

A new external implementation must declare `EXTERNALLY_BACKED = True` and
exactly one real model field in `LOCATOR_FIELDS`. Keep the locator out of
`POLARS_SCHEMA` and the identity payload; the store owns the location relation.
Identity describes verified content, so relocating equal bytes preserves it.
Provide or inherit `verify_external_content()` and `_materialize_content()`
with bounded reads that check both digest and byte count and reject changed
content. Preserve the base integrity check when overriding verification.
Credentials and temporary capability URLs do not belong in durable locations.
If no public base fits, implement and test domain-owned I/O; do not import
private framework helpers or expand core APIs while scaffolding.

Reserve `FileRefArtifact` for scientific payloads, not operational logs or
runtime telemetry. `PublicationExport` omits `_artisan/diagnostics/` while
treating scientific artifacts and `FileRefArtifact` carriers as immutable
protected evidence (see
[contracts and examples](references/contracts-and-examples.md)).
Compressed archive carriers bypass raw-byte redaction scanning during export,
so any scientific archive must normalize member order and timestamps and
exclude operational paths.

## Verify the authored type

Exercise behavior appropriate to the changed representation:

- Registration resolves the type key to the model; a draft has no ID.
- Finalization is deterministic and idempotent, including across origin steps.
  Changed content, name, extension, or semantic metadata changes identity.
  Invalid content-derived descriptors fail before finalization.
- `from_row(artifact.to_row())` preserves the ID and every persisted field,
  including metadata and any structured columns. Protected-field mutation
  fails; an ID-only reference cannot serialize as a hydrated row.
- Materializing into an existing temporary directory writes the original
  bytes. External types additionally verify relocation and reject changed
  bytes or byte counts.
- For a new type, use an importable temporary domain package and a minimal
  local pipeline with a fresh store. Its creator returns a draft and declares
  `derives_from={"inputs": []}` for a generative output, together with
  an explicit empty lineage list for that output role. Confirm the step
  succeeds and pipeline `finalize()` reports `overall_success=True`.
  In a separate Python process, import the package before opening
  `ArtifactStore(delta_root)` from `artisan.storage`. Retrieve the committed ID
  with `get_artifact(id, hydrate=False)` and `get_artifact(id, hydrate=True)`;
  both must have the custom model type, with content absent only in the former.
  Materialize the hydrated artifact and compare bytes.

If the request includes a producing operation, use the `operation-write` skill
for its lifecycle. Keep smoke packages and stores in temporary directories; add
domain tests alongside the authored model rather than permanent sample types to
Artisan core.
