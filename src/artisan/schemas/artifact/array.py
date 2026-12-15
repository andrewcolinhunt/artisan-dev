"""Entity-indexed scientific n-body array artifact schema."""

from __future__ import annotations

import itertools
import json
import math
import os
import struct
import sys
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Self, cast

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
from pyarrow import ipc
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    field_validator,
    model_validator,
)

from artisan.errors import ArtifactIntegrityError
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.common import get_compound_extension
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.provenance.occurrence import ReferenceContext, RequiredReference
from artisan.utils.filename import strip_extensions

if TYPE_CHECKING:
    import numpy as np
    import numpy.ma as np_ma

ArrayLayout = Literal["dense", "sparse"]
ArrayDType = Literal[
    "float32", "float64", "int32", "int64", "bool", "string", "category"
]
ArraySymmetry = Literal["ordered", "unordered", "reversal_invariant"]
MissingSemantics = Literal["none", "not_qualifying", "unevaluated", "nan_undefined"]

_PAYLOAD_DOMAIN_PREFIX = b"artisan.array-payload\0"
_ARROW_SCHEMA_METADATA_KEY = b"artisan.array"

_F32_NEG_ZERO = 0x80000000
_CANONICAL_F32_NAN = 0x7FC00000
_F64_NEG_ZERO = 0x8000000000000000
_CANONICAL_F64_NAN = 0x7FF8000000000000

_ARROW_SCALAR_TYPES: dict[str, pa.DataType] = {
    "float32": pa.float32(),
    "float64": pa.float64(),
    "int32": pa.int32(),
    "int64": pa.int64(),
    "bool": pa.bool_(),
    "string": pa.string(),
}

_VALID_DTYPES = frozenset({*_ARROW_SCALAR_TYPES, "category"})
_VALID_LAYOUTS = frozenset({"dense", "sparse"})
_VALID_SYMMETRIES = frozenset({"ordered", "unordered", "reversal_invariant"})
_VALID_MISSING_SEMANTICS = frozenset(
    {"none", "not_qualifying", "unevaluated", "nan_undefined"}
)


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


class ArrayAxis(BaseModel):
    """Describe one entity dimension of an ``ArrayArtifact``."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    entity_type: str = Field(min_length=1)
    length: int = Field(ge=0)
    name: str | None = Field(default=None, min_length=1)
    subject_id: str | None = Field(default=None, pattern=r"^[0-9a-fA-F]{32}$")
    coords: dict[str, list[Any]] = Field(default_factory=dict)

    @field_validator("length", mode="before")
    @classmethod
    def _reject_bool_length(cls, value: Any) -> Any:
        if isinstance(value, bool):
            msg = "ArrayAxis length must be an integer, not bool"
            raise ValueError(msg)
        return value

    @model_validator(mode="after")
    def _validate_coords(self) -> Self:
        for key, values in self.coords.items():
            if not key:
                msg = "ArrayAxis coord keys must be non-empty strings"
                raise ValueError(msg)
            if len(values) != self.length:
                msg = (
                    f"ArrayAxis coord {key!r} length {len(values)} "
                    f"does not match axis length {self.length}"
                )
                raise ValueError(msg)
            try:
                json.dumps(values, allow_nan=False)
            except (TypeError, ValueError) as exc:
                msg = (
                    f"ArrayAxis coord {key!r} must contain only finite "
                    "JSON-serializable values"
                )
                raise ValueError(msg) from exc
        return self


class ArrayArtifact(Artifact):
    """Entity-indexed scientific n-body array stored as Arrow IPC."""

    POLARS_SCHEMA: ClassVar[dict[str, type[pl.DataType]]] = {
        "artifact_id": pl.String,
        "origin_step_number": pl.Int32,
        "array_name": pl.String,
        "n_body": pl.Int32,
        "layout": pl.String,
        "dtype": pl.String,
        "axis_types": pl.String,
        "shape": pl.String,
        "value_shape": pl.String,
        "categories": pl.String,
        "units": pl.String,
        "symmetry": pl.String,
        "missing_semantics": pl.String,
        "fill_value": pl.String,
        "axes": pl.String,
        "payload": pl.Binary,
        "original_name": pl.String,
        "extension": pl.String,
        "metadata": pl.String,
    }

    artifact_type: str = Field(default=ArtifactTypes.ARRAY, frozen=True)
    array_name: str | None = Field(default=None, min_length=1)
    n_body: int | None = Field(default=None, ge=0)
    layout: ArrayLayout | None = None
    dtype: ArrayDType | None = None
    axis_types: tuple[str, ...] | None = None
    shape: tuple[int, ...] | None = None
    value_shape: tuple[int, ...] | None = None
    categories: tuple[str, ...] | None = None
    units: str | None = None
    symmetry: ArraySymmetry | None = None
    missing_semantics: MissingSemantics | None = None
    fill_value: Any = None
    axes: tuple[ArrayAxis, ...] | None = None
    payload: bytes | None = None
    original_name: str | None = None
    extension: str | None = None

    _cached_arrow: pa.Table | None = PrivateAttr(default=None)

    @field_validator("n_body", mode="before")
    @classmethod
    def _reject_bool_n_body(cls, value: Any) -> Any:
        if isinstance(value, bool):
            msg = "n_body must be an integer, not bool"
            raise ValueError(msg)
        return value

    @classmethod
    def draft_dense(
        cls,
        array_name: str,
        values: Any,
        axes: Sequence[ArrayAxis],
        *,
        dtype: ArrayDType | None = None,
        value_shape: tuple[int, ...] = (),
        categories: Sequence[str] | None = None,
        units: str | None = None,
        symmetry: ArraySymmetry = "ordered",
        missing_semantics: MissingSemantics = "none",
        original_name: str,
        step_number: int | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Self:
        """Create a mutable dense ``ArrayArtifact`` draft.

        Args:
            array_name: Semantic name of the array (for example ``"pae"``).
            values: Dense values matching ``shape + value_shape`` as Python
                sequences, NumPy arrays/masked arrays, Arrow arrays, or Polars Series.
            axes: Axis descriptors ordered by outer dimension (``n_body >= 0``).
            dtype: Logical element dtype. Required when ``values`` does not
                carry an unambiguous type.
            value_shape: Shape of each vector/tensor entry; ``()`` for scalars.
            categories: Closed ordered category labels for ``dtype="category"``.
            units: Optional physical unit string.
            symmetry: Symmetry invariant across axes (``ordered``,
                ``unordered``, or ``reversal_invariant``).
            missing_semantics: Semantic meaning of Arrow null slots.
            original_name: Filename whose stem and extension are preserved.
            step_number: Pipeline origin step number, or None for standalone drafts.
            metadata: Optional JSON-serializable metadata dict.

        Returns:
            Unfinalized dense artifact draft of ``cls``.

        Raises:
            ValueError: If descriptors, shape, categories, or symmetry are invalid.
        """
        axis_tuple = tuple(axes)
        vshape = tuple(value_shape)
        resolved_dtype, resolved_cats = _resolve_dtype_and_categories(
            values, dtype, categories, vshape
        )
        _validate_descriptor_values(
            array_name=array_name,
            axes=axis_tuple,
            layout="dense",
            dtype=resolved_dtype,
            value_shape=vshape,
            categories=resolved_cats,
            symmetry=symmetry,
            missing_semantics=missing_semantics,
            fill_value=None,
        )
        shape = tuple(axis.length for axis in axis_tuple)
        arrow_col = _coerce_values(values, shape, vshape, resolved_dtype, resolved_cats)
        if symmetry != "ordered":
            _validate_dense_symmetry(arrow_col, shape, vshape, resolved_dtype, symmetry)
        table = pa.table({"values": arrow_col})
        payload_bytes = _encode_ipc_stream(table)
        return cls(
            artifact_id=None,
            origin_step_number=step_number,
            array_name=array_name,
            n_body=len(axis_tuple),
            layout="dense",
            dtype=resolved_dtype,
            axis_types=tuple(axis.entity_type for axis in axis_tuple),
            shape=shape,
            value_shape=vshape,
            categories=resolved_cats,
            units=units,
            symmetry=symmetry,
            missing_semantics=missing_semantics,
            fill_value=None,
            axes=axis_tuple,
            payload=payload_bytes,
            original_name=strip_extensions(original_name),
            extension=get_compound_extension(original_name),
            metadata=metadata or {},
        )

    @classmethod
    def draft_sparse(
        cls,
        array_name: str,
        indices: Any,
        values: Any,
        axes: Sequence[ArrayAxis],
        *,
        dtype: ArrayDType | None = None,
        value_shape: tuple[int, ...] = (),
        categories: Sequence[str] | None = None,
        units: str | None = None,
        symmetry: ArraySymmetry = "ordered",
        missing_semantics: MissingSemantics = "not_qualifying",
        fill_value: Any = None,
        original_name: str,
        step_number: int | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Self:
        """Create a mutable sparse coordinate ``ArrayArtifact`` draft.

        Args:
            array_name: Semantic name of the array (for example ``"contacts"``).
            indices: Entry coordinate tuples or 2-D integer array of shape
                ``(nnz, n_body)``.
            values: Entry values matching ``(nnz, *value_shape)``.
            axes: Axis descriptors ordered by coordinate column (``n_body >= 1``).
            dtype: Logical element dtype. Required when ``values`` does not
                carry an unambiguous type.
            value_shape: Shape of each vector/tensor entry; ``()`` for scalars.
            categories: Closed ordered category labels for ``dtype="category"``.
            units: Optional physical unit string.
            symmetry: Symmetry invariant used to canonicalize and validate tuples.
            missing_semantics: Semantic meaning of omitted or null entries.
            fill_value: Optional implicit value for omitted coordinate entries.
            original_name: Filename whose stem and extension are preserved.
            step_number: Pipeline origin step number, or None for standalone drafts.
            metadata: Optional JSON-serializable metadata dict.

        Returns:
            Unfinalized sparse coordinate artifact draft of ``cls``.

        Raises:
            ValueError: If coordinates are out of bounds, duplicated, or invalid.
        """
        axis_tuple = tuple(axes)
        vshape = tuple(value_shape)
        resolved_dtype, resolved_cats = _resolve_dtype_and_categories(
            values, dtype, categories, vshape
        )
        canonical_fill = (
            _canonicalize_fill_value(fill_value, resolved_dtype, vshape, resolved_cats)
            if fill_value is not None
            else None
        )
        _validate_descriptor_values(
            array_name=array_name,
            axes=axis_tuple,
            layout="sparse",
            dtype=resolved_dtype,
            value_shape=vshape,
            categories=resolved_cats,
            symmetry=symmetry,
            missing_semantics=missing_semantics,
            fill_value=canonical_fill,
        )
        shape = tuple(axis.length for axis in axis_tuple)
        idx_tuples, order = _coerce_and_canonicalize_sparse_indices(
            indices, shape, symmetry
        )
        nnz = len(idx_tuples)
        arrow_values = _coerce_values(
            values, (nnz,), vshape, resolved_dtype, resolved_cats
        )
        if order is not None:
            arrow_values = pc.take(arrow_values, pa.array(order, type=pa.int32()))
        columns: dict[str, pa.Array] = {
            f"i{d}": pa.array([row[d] for row in idx_tuples], type=pa.int32())
            for d in range(len(axis_tuple))
        }
        columns["values"] = arrow_values
        payload_bytes = _encode_ipc_stream(pa.table(columns))
        return cls(
            artifact_id=None,
            origin_step_number=step_number,
            array_name=array_name,
            n_body=len(axis_tuple),
            layout="sparse",
            dtype=resolved_dtype,
            axis_types=tuple(axis.entity_type for axis in axis_tuple),
            shape=shape,
            value_shape=vshape,
            categories=resolved_cats,
            units=units,
            symmetry=symmetry,
            missing_semantics=missing_semantics,
            fill_value=canonical_fill,
            axes=axis_tuple,
            payload=payload_bytes,
            original_name=strip_extensions(original_name),
            extension=get_compound_extension(original_name),
            metadata=metadata or {},
        )

    def _has_complete_descriptors(self) -> bool:
        return all(
            value is not None
            for value in (
                self.array_name,
                self.n_body,
                self.layout,
                self.dtype,
                self.axes,
                self.axis_types,
                self.shape,
                self.value_shape,
                self.symmetry,
                self.missing_semantics,
            )
        )

    def _validate_identity_descriptors(self) -> None:
        if self.payload is None:
            return
        if not self._has_complete_descriptors():
            msg = f"{type(self).__name__} is missing required descriptor fields"
            raise ValueError(msg)
        assert self.array_name is not None
        assert self.n_body is not None
        assert self.layout is not None
        assert self.dtype is not None
        assert self.axes is not None
        assert self.axis_types is not None
        assert self.shape is not None
        assert self.value_shape is not None
        assert self.symmetry is not None
        assert self.missing_semantics is not None

        if self.n_body != len(self.axes):
            msg = f"n_body {self.n_body} does not match len(axes) {len(self.axes)}"
            raise ValueError(msg)
        expected_axis_types = tuple(axis.entity_type for axis in self.axes)
        if self.axis_types != expected_axis_types:
            msg = "axis_types does not match axes entity types"
            raise ValueError(msg)
        expected_shape = tuple(axis.length for axis in self.axes)
        if self.shape != expected_shape:
            msg = "shape does not match axes lengths"
            raise ValueError(msg)

        _validate_descriptor_values(
            array_name=self.array_name,
            axes=self.axes,
            layout=self.layout,
            dtype=self.dtype,
            value_shape=self.value_shape,
            categories=self.categories,
            symmetry=self.symmetry,
            missing_semantics=self.missing_semantics,
            fill_value=self.fill_value,
        )

        table = _read_ipc_table(self.payload)
        _validate_arrow_table(
            table,
            layout=self.layout,
            n_body=self.n_body,
            shape=self.shape,
            value_shape=self.value_shape,
            dtype=self.dtype,
            categories=self.categories,
            symmetry=self.symmetry,
        )

    def _validate_stored_identity(self) -> None:
        try:
            self._validate_identity_descriptors()
        except (ValueError, pa.ArrowException) as exc:
            msg = f"Stored {self.artifact_type} artifact has invalid descriptors or payload"
            raise ArtifactIntegrityError(msg) from exc
        super()._validate_stored_identity()

    def _identity_payload(self) -> bytes | None:
        if self.payload is None or not self._has_complete_descriptors():
            return None
        assert self.axes is not None
        assert self.value_shape is not None
        assert self.dtype is not None
        assert self.layout is not None
        assert self.n_body is not None

        try:
            table = _read_ipc_table(self.payload)
        except (pa.ArrowException, ValueError) as exc:
            msg = f"Invalid Arrow IPC payload on {self.artifact_type} artifact"
            raise ArtifactIntegrityError(msg) from exc

        normalized_fill = (
            _canonicalize_fill_value(
                self.fill_value, self.dtype, self.value_shape, self.categories
            )
            if self.fill_value is not None
            else None
        )
        header = {
            "array_name": self.array_name,
            "axes": [axis.model_dump() for axis in self.axes],
            "layout": self.layout,
            "dtype": self.dtype,
            "value_shape": list(self.value_shape),
            "categories": list(self.categories)
            if self.categories is not None
            else None,
            "units": self.units,
            "symmetry": self.symmetry,
            "missing_semantics": self.missing_semantics,
            "fill_value": normalized_fill,
        }
        header_bytes = _canonical_json(header).encode("utf-8")
        parts: list[bytes] = [
            _PAYLOAD_DOMAIN_PREFIX,
            len(header_bytes).to_bytes(8, "big"),
            header_bytes,
        ]
        if self.layout == "sparse":
            for d in range(self.n_body):
                idx_col = table.column(f"i{d}").combine_chunks()
                idx_bytes = _int32_buffer_bytes(idx_col)
                parts.append(len(idx_bytes).to_bytes(8, "big"))
                parts.append(idx_bytes)

        values_col = table.column("values").combine_chunks()
        outer_valid, leaf_valid, leaf = _extract_leaf_and_validity(
            values_col, self.value_shape
        )
        if self.value_shape:
            outer_bitmap = _validity_bitmap_bytes(outer_valid)
            parts.append(len(outer_bitmap).to_bytes(8, "big"))
            parts.append(outer_bitmap)
        leaf_bitmap = _validity_bitmap_bytes(leaf_valid)
        parts.append(len(leaf_bitmap).to_bytes(8, "big"))
        parts.append(leaf_bitmap)

        value_bytes = _canonical_leaf_bytes(leaf, leaf_valid, self.dtype)
        parts.append(len(value_bytes).to_bytes(8, "big"))
        parts.append(value_bytes)
        return b"".join(parts)

    def _row_encoders(self) -> dict[str, Callable[[], Any]]:
        return {
            **super()._row_encoders(),
            "axis_types": lambda: _canonical_json(list(self.axis_types))
            if self.axis_types is not None
            else None,
            "shape": lambda: _canonical_json(list(self.shape))
            if self.shape is not None
            else None,
            "value_shape": lambda: _canonical_json(list(self.value_shape))
            if self.value_shape is not None
            else None,
            "categories": lambda: _canonical_json(list(self.categories))
            if self.categories is not None
            else None,
            "fill_value": lambda: _canonical_json(self.fill_value)
            if self.fill_value is not None
            else None,
            "axes": lambda: _canonical_json([axis.model_dump() for axis in self.axes])
            if self.axes is not None
            else None,
        }

    @classmethod
    def _row_decoders(cls) -> dict[str, Callable[[Any], Any]]:
        return {
            **super()._row_decoders(),
            "axis_types": lambda raw: tuple(json.loads(raw))
            if raw is not None
            else None,
            "shape": lambda raw: tuple(json.loads(raw)) if raw is not None else None,
            "value_shape": lambda raw: tuple(json.loads(raw))
            if raw is not None
            else None,
            "categories": lambda raw: tuple(json.loads(raw))
            if raw is not None
            else None,
            "fill_value": lambda raw: json.loads(raw) if raw is not None else None,
            "axes": lambda raw: tuple(
                ArrayAxis.model_validate(item) for item in json.loads(raw)
            )
            if raw is not None
            else None,
        }

    def to_arrow(self) -> pa.Table:
        """Decode the Arrow IPC payload as a ``pyarrow.Table``.

        Returns:
            Combined-chunk Arrow table containing ``values`` (and ``i0..`` for sparse).

        Raises:
            ValueError: If the artifact is not hydrated.
            ArtifactIntegrityError: If finalized state was mutated after freezing.
        """
        if self.payload is None:
            msg = f"Cannot read {type(self).__name__}: artifact not hydrated"
            raise ValueError(msg)
        self._assert_identity_intact()
        if self.is_finalized and self._cached_arrow is not None:
            return self._cached_arrow
        table = _read_ipc_table(self.payload)
        if self.is_finalized:
            self._cached_arrow = table
        return table

    def to_polars(self) -> pl.DataFrame:
        """Decode the payload as a ``polars.DataFrame`` with closed Enum categories.

        Returns:
            Polars DataFrame preserving ``pl.Enum(categories)`` for categorical arrays.

        Raises:
            ValueError: If the artifact is not hydrated.
            ArtifactIntegrityError: If finalized state was mutated after freezing.
        """
        table = self.to_arrow()
        df = cast("pl.DataFrame", pl.from_arrow(table))
        if self.dtype == "category":
            assert self.categories is not None
            df = df.with_columns(pl.col("values").cast(pl.Enum(self.categories)))
        return df

    def to_numpy(
        self, *, masked: bool = False, copy: bool = False
    ) -> np.ndarray | np_ma.MaskedArray:
        """Return a dense array as a NumPy ``ndarray`` or ``MaskedArray``.

        Args:
            masked: When True, always return a ``numpy.ma.MaskedArray`` carrying
                inverted Arrow validity as the mask. When False, reject nulls.
            copy: When True, return an owned writable array buffer.

        Returns:
            Reshaped array of shape ``shape + value_shape``.

        Raises:
            ValueError: If unhydrated, non-dense, or null-containing with ``masked=False``.
        """
        if self.payload is None:
            msg = f"Cannot read {type(self).__name__}: artifact not hydrated"
            raise ValueError(msg)
        if self.layout != "dense":
            msg = "to_numpy() requires layout='dense'; use to_coo() for sparse arrays"
            raise ValueError(msg)
        assert self.shape is not None
        assert self.value_shape is not None
        assert self.dtype is not None
        table = self.to_arrow()
        col = table.column("values").combine_chunks()
        target_shape = (*self.shape, *self.value_shape)
        return _arrow_to_numpy(
            col,
            target_shape=target_shape,
            value_shape=self.value_shape,
            dtype=self.dtype,
            masked=masked,
            copy=copy,
        )

    def to_coo(
        self, *, masked: bool = False, copy: bool = False
    ) -> tuple[np.ndarray, np.ndarray | np_ma.MaskedArray]:
        """Return a sparse coordinate array as ``(indices, values)`` NumPy arrays.

        Args:
            masked: When True, return a ``numpy.ma.MaskedArray`` for ``values``.
                When False, reject null entries.
            copy: When True, return an owned writable ``values`` buffer.

        Returns:
            Tuple of ``int32`` coordinate matrix of shape ``(nnz, n_body)`` and
            values array of shape ``(nnz, *value_shape)``.

        Raises:
            ValueError: If unhydrated, non-sparse, or null-containing with ``masked=False``.
        """
        import numpy as np

        if self.payload is None:
            msg = f"Cannot read {type(self).__name__}: artifact not hydrated"
            raise ValueError(msg)
        if self.layout != "sparse":
            msg = "to_coo() requires layout='sparse'; use to_numpy() for dense arrays"
            raise ValueError(msg)
        assert self.n_body is not None
        assert self.value_shape is not None
        assert self.dtype is not None
        table = self.to_arrow()
        nnz = table.num_rows
        if nnz == 0:
            indices = np.empty((0, self.n_body), dtype=np.int32)
        else:
            idx_cols = [
                table.column(f"i{d}").combine_chunks().to_numpy(zero_copy_only=False)
                for d in range(self.n_body)
            ]
            indices = np.column_stack(idx_cols).astype(np.int32, copy=False)
        values_col = table.column("values").combine_chunks()
        values = _arrow_to_numpy(
            values_col,
            target_shape=(nnz, *self.value_shape),
            value_shape=self.value_shape,
            dtype=self.dtype,
            masked=masked,
            copy=copy,
        )
        return indices, values

    def _materialize_content(self, directory: str, *, fs: Any = None) -> str:
        """Write a self-describing Arrow IPC file with ``artisan.array`` metadata."""
        if self.payload is None:
            msg = "Cannot materialize: artifact not hydrated"
            raise ValueError(msg)
        if self.artifact_id is None:
            msg = "Cannot materialize: artifact not finalized (no artifact_id)"
            raise ValueError(msg)
        table = self.to_arrow()
        descriptor_meta = {
            "artifact_id": self.artifact_id,
            "artifact_type": self.artifact_type,
            "array_name": self.array_name,
            "n_body": self.n_body,
            "layout": self.layout,
            "dtype": self.dtype,
            "shape": list(self.shape) if self.shape is not None else None,
            "value_shape": list(self.value_shape)
            if self.value_shape is not None
            else None,
            "categories": list(self.categories)
            if self.categories is not None
            else None,
            "units": self.units,
            "symmetry": self.symmetry,
            "missing_semantics": self.missing_semantics,
            "fill_value": self.fill_value,
            "axes": [axis.model_dump() for axis in self.axes]
            if self.axes is not None
            else None,
            "original_name": self.original_name,
            "metadata": self.metadata,
        }
        schema_meta = dict(table.schema.metadata or {})
        schema_meta[_ARROW_SCHEMA_METADATA_KEY] = _canonical_json(
            descriptor_meta
        ).encode("utf-8")
        schema = table.schema.with_metadata(schema_meta)
        arrays = [table.column(name).combine_chunks() for name in table.column_names]
        batch = pa.RecordBatch.from_arrays(arrays, schema=schema)

        filename = f"{self.artifact_id}{self.extension or '.arrow'}"
        path = os.path.join(directory, filename)
        with open(path, "wb") as sink, ipc.new_file(sink, schema) as writer:
            writer.write_batch(batch)
        self.materialized_path = path
        return path


def resolve_array_references(
    artifact: Artifact, context: ReferenceContext
) -> tuple[RequiredReference, ...]:
    """Resolve unique non-None ``axis.subject_id`` occurrences against context.

    Args:
        artifact: Finalized ``ArrayArtifact`` (or subclass) being checked.
        context: Admitted input/parent reference context.

    Returns:
        Deduplicated tuple of resolved subject artifact references.

    Raises:
        ValueError: If axes are missing or a bound ``subject_id`` is absent
            or ambiguous in ``context``.
    """
    if (
        not isinstance(artifact, ArrayArtifact)
        or artifact.payload is None
        or artifact.axes is None
    ):
        msg = "Array reference resolution requires hydrated array axes"
        raise ValueError(msg)
    references: list[RequiredReference] = []
    subject_ids = dict.fromkeys(
        axis.subject_id for axis in artifact.axes if axis.subject_id is not None
    )
    for subject_id in subject_ids:
        matches = [
            (address, candidate)
            for address, candidate in context.artifacts.items()
            if candidate.artifact_id == subject_id
        ]
        direct = [item for item in matches if item[0] in context.direct_parents]
        selected = direct or matches
        if len(selected) != 1:
            msg = "Array referent is missing or ambiguous"
            raise ValueError(msg)
        address, candidate = selected[0]
        references.append(
            RequiredReference(
                address=address,
                artifact_id=subject_id,
                artifact_type=candidate.artifact_type,
            )
        )
    return tuple(references)


class ArrayTypeDef(ArtifactTypeDef):
    """Type definition for ``ArrayArtifact``."""

    key = ArtifactTypes.ARRAY
    table_path = "artifacts/arrays"
    model = ArrayArtifact
    required_references = staticmethod(resolve_array_references)


# ---------------------------------------------------------------------------
# Descriptor, Arrow IPC, Symmetry, and Canonical Hashing Helpers
# ---------------------------------------------------------------------------


def _is_array_like(value: Any) -> bool:
    if isinstance(value, (pl.Series, list, tuple, bytes, bytearray, str)):
        return False
    if isinstance(value, (pa.Array, pa.ChunkedArray)):
        return False
    return (
        hasattr(value, "shape") and hasattr(value, "dtype") and hasattr(value, "ravel")
    )


def _unwrap_arrow_leaf_type(
    arrow_type: pa.DataType, value_shape: tuple[int, ...]
) -> pa.DataType:
    current = arrow_type
    for dim in value_shape:
        if not isinstance(current, pa.FixedSizeListType) or current.list_size != dim:
            msg = f"Expected FixedSizeList matching value_shape {value_shape}, got {arrow_type}"
            raise ValueError(msg)
        current = current.value_type
    return current


def _unwrap_polars_leaf_dtype(pl_dtype: Any, value_shape: tuple[int, ...]) -> Any:
    current: Any = pl_dtype
    for dim in value_shape:
        if not isinstance(current, pl.Array) or current.size != dim:
            msg = f"Expected Polars Array matching value_shape {value_shape}, got {pl_dtype}"
            raise ValueError(msg)
        current = current.inner
    return current


def _resolve_dtype_and_categories(
    values: Any,
    dtype: ArrayDType | None,
    categories: Sequence[str] | None,
    value_shape: tuple[int, ...],
) -> tuple[ArrayDType, tuple[str, ...] | None]:
    resolved_cats = tuple(categories) if categories is not None else None
    if dtype is not None:
        if dtype not in _VALID_DTYPES:
            msg = f"Unsupported array dtype {dtype!r}"
            raise ValueError(msg)
        if dtype == "category" and resolved_cats is None:
            resolved_cats = _infer_categories_from_values(values, value_shape)
        return dtype, resolved_cats

    if resolved_cats is not None:
        return "category", resolved_cats

    if isinstance(values, pl.Series):
        leaf_pl = _unwrap_polars_leaf_dtype(values.dtype, value_shape)
        if isinstance(leaf_pl, pl.Enum):
            return "category", tuple(leaf_pl.categories)
        mapping: dict[type[pl.DataType], ArrayDType] = {
            pl.Float32: "float32",
            pl.Float64: "float64",
            pl.Int32: "int32",
            pl.Int64: "int64",
            pl.Boolean: "bool",
            pl.String: "string",
        }
        inferred = mapping.get(type(leaf_pl))
        if inferred is not None:
            return inferred, None
    elif isinstance(values, (pa.Array, pa.ChunkedArray)):
        leaf_pa = _unwrap_arrow_leaf_type(values.type, value_shape)
        if isinstance(leaf_pa, pa.DictionaryType):
            cats = _infer_categories_from_values(values, value_shape)
            if cats is not None:
                return "category", cats
        for key, target in _ARROW_SCALAR_TYPES.items():
            if leaf_pa == target:
                return cast("ArrayDType", key), None
        if pa.types.is_large_string(leaf_pa) or pa.types.is_string_view(leaf_pa):
            return "string", None
    elif _is_array_like(values):
        np_dtype = values.dtype
        kind = getattr(np_dtype, "kind", None)
        name = str(np_dtype)
        if name in {"float32", "float64", "int32", "int64", "bool"}:
            return cast("ArrayDType", name), None
        if kind == "U":
            return "string", None

    msg = "dtype is required when values do not carry an unambiguous type"
    raise ValueError(msg)


def _infer_categories_from_values(
    values: Any, value_shape: tuple[int, ...]
) -> tuple[str, ...] | None:
    if isinstance(values, pl.Series):
        leaf = _unwrap_polars_leaf_dtype(values.dtype, value_shape)
        if isinstance(leaf, pl.Enum):
            return tuple(leaf.categories)
    elif isinstance(values, pa.DictionaryArray) and not value_shape:
        return tuple(values.dictionary.to_pylist())
    elif (
        isinstance(values, pa.ChunkedArray)
        and not value_shape
        and values.num_chunks > 0
    ):
        first = values.chunk(0)
        if isinstance(first, pa.DictionaryArray):
            return tuple(first.dictionary.to_pylist())
    return None


def _validate_descriptor_values(
    *,
    array_name: str,
    axes: tuple[ArrayAxis, ...],
    layout: ArrayLayout,
    dtype: ArrayDType,
    value_shape: tuple[int, ...],
    categories: tuple[str, ...] | None,
    symmetry: ArraySymmetry,
    missing_semantics: MissingSemantics,
    fill_value: Any,
) -> None:
    if not array_name:
        msg = "array_name must be a non-empty string"
        raise ValueError(msg)
    if layout not in _VALID_LAYOUTS:
        msg = f"Unsupported layout {layout!r}"
        raise ValueError(msg)
    if dtype not in _VALID_DTYPES:
        msg = f"Unsupported dtype {dtype!r}"
        raise ValueError(msg)
    if symmetry not in _VALID_SYMMETRIES:
        msg = f"Unsupported symmetry {symmetry!r}"
        raise ValueError(msg)
    if missing_semantics not in _VALID_MISSING_SEMANTICS:
        msg = f"Unsupported missing_semantics {missing_semantics!r}"
        raise ValueError(msg)

    axis_names = [axis.name for axis in axes if axis.name is not None]
    if len(axis_names) != len(set(axis_names)):
        msg = "Non-None axis names within one array must be distinct"
        raise ValueError(msg)

    if any(type(cast(object, dim)) is not int or dim < 1 for dim in value_shape):
        msg = "Every value_shape dimension must be a positive integer (>= 1)"
        raise ValueError(msg)

    n_body = len(axes)
    if layout == "sparse" and n_body < 1:
        msg = "Sparse layout requires n_body >= 1"
        raise ValueError(msg)
    if layout == "dense" and fill_value is not None:
        msg = "Dense layout requires fill_value=None"
        raise ValueError(msg)

    if dtype == "category":
        if value_shape != ():
            msg = "dtype='category' is restricted to scalar entries (value_shape == ())"
            raise ValueError(msg)
        if not categories:
            msg = "dtype='category' requires non-empty categories"
            raise ValueError(msg)
        if any(not isinstance(cast(object, cat), str) or not cat for cat in categories):
            msg = "categories must contain non-empty strings"
            raise ValueError(msg)
        if len(set(categories)) != len(categories):
            msg = "categories must contain unique strings"
            raise ValueError(msg)
    elif categories is not None:
        msg = f"categories must be None when dtype={dtype!r}"
        raise ValueError(msg)

    if fill_value is not None:
        _validate_fill_value(fill_value, dtype, value_shape, categories)

    if symmetry != "ordered":
        if n_body < 2:
            msg = f"symmetry={symmetry!r} requires n_body >= 2"
            raise ValueError(msg)
        sigs = [(axis.entity_type, axis.length, axis.subject_id) for axis in axes]
        if symmetry == "unordered" and len(set(sigs)) != 1:
            msg = "symmetry='unordered' requires all axes to share (entity_type, length, subject_id)"
            raise ValueError(msg)
        if symmetry == "reversal_invariant":
            for d in range(n_body // 2):
                if sigs[d] != sigs[n_body - 1 - d]:
                    msg = (
                        "symmetry='reversal_invariant' requires mirror axes to share "
                        "(entity_type, length, subject_id)"
                    )
                    raise ValueError(msg)


def _canonicalize_fill_value(
    value: Any,
    dtype: ArrayDType,
    value_shape: tuple[int, ...],
    categories: tuple[str, ...] | None,
) -> Any:
    if hasattr(value, "tolist") and not isinstance(value, (list, tuple, str, bytes)):
        value = value.tolist()
    elif hasattr(value, "item") and not isinstance(value, (list, tuple, str, bytes)):
        value = value.item()

    if value_shape:
        if not isinstance(value, (list, tuple)):
            msg = f"fill_value must match value_shape {value_shape}"
            raise ValueError(msg)
        if len(value) != value_shape[0]:
            msg = (
                f"fill_value dimension length {len(value)} does not match "
                f"value_shape dimension {value_shape[0]}"
            )
            raise ValueError(msg)
        return [
            _canonicalize_fill_value(item, dtype, value_shape[1:], categories)
            for item in value
        ]

    if dtype in ("float32", "float64"):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            msg = f"fill_value for dtype={dtype!r} must be a finite number"
            raise ValueError(msg)
        fval = float(value)
        if not math.isfinite(fval):
            msg = "fill_value must be finite (NaN/Infinity are forbidden)"
            raise ValueError(msg)
        if dtype == "float32":
            try:
                f32_val = struct.unpack("<f", struct.pack("<f", fval))[0]
            except OverflowError as exc:
                msg = "fill_value overflows float32"
                raise ValueError(msg) from exc
            if not math.isfinite(f32_val):
                msg = "fill_value overflows float32"
                raise ValueError(msg)
        return 0.0 if fval == 0.0 else fval

    if dtype in ("int32", "int64"):
        if isinstance(value, bool) or not isinstance(value, int):
            msg = f"fill_value for dtype={dtype!r} must be an int"
            raise ValueError(msg)
        low, high = (-(2**31), 2**31 - 1) if dtype == "int32" else (-(2**63), 2**63 - 1)
        if not (low <= value <= high):
            msg = f"fill_value {value} out of range for {dtype}"
            raise ValueError(msg)
        return value

    if dtype == "bool":
        if not isinstance(value, bool):
            msg = "fill_value for dtype='bool' must be a bool"
            raise ValueError(msg)
        return value

    if dtype == "string":
        if not isinstance(value, str):
            msg = "fill_value for dtype='string' must be a str"
            raise ValueError(msg)
        return value

    if not isinstance(value, str) or categories is None or value not in categories:
        msg = f"fill_value {value!r} is not in declared categories"
        raise ValueError(msg)
    return value


def _validate_fill_value(
    value: Any,
    dtype: ArrayDType,
    value_shape: tuple[int, ...],
    categories: tuple[str, ...] | None,
) -> None:
    canonical = _canonicalize_fill_value(value, dtype, value_shape, categories)
    try:
        json.dumps(canonical, allow_nan=False)
    except (TypeError, ValueError) as exc:
        msg = "fill_value must be finite JSON-serializable"
        raise ValueError(msg) from exc


def _target_arrow_type(
    dtype: ArrayDType,
    value_shape: tuple[int, ...],
    categories: tuple[str, ...] | None,
) -> pa.DataType:
    if dtype == "category":
        assert categories is not None
        current: pa.DataType = pa.dictionary(pa.int32(), pa.string())
    else:
        current = _ARROW_SCALAR_TYPES[dtype]
    for dim in reversed(value_shape):
        current = pa.list_(current, dim)
    return current


def _wrap_fixed_size_lists(leaf: pa.Array, value_shape: tuple[int, ...]) -> pa.Array:
    current = leaf
    for dim in reversed(value_shape):
        current = pa.FixedSizeListArray.from_arrays(current, dim)
    return current


def _coerce_leaf_sequence(
    items: Sequence[Any],
    dtype: ArrayDType,
    categories: tuple[str, ...] | None,
) -> pa.Array:
    for item in items:
        _validate_python_leaf_item(item, dtype, categories)
    if dtype == "category":
        assert categories is not None
        return _encode_category_array(pa.array(items, type=pa.string()), categories)
    return pa.array(items, type=_ARROW_SCALAR_TYPES[dtype])


def _encode_category_array(
    str_arr: pa.Array, categories: tuple[str, ...]
) -> pa.DictionaryArray:
    if pa.types.is_null(str_arr.type):
        indices = pa.nulls(len(str_arr), type=pa.int32())
        return pa.DictionaryArray.from_arrays(
            indices, pa.array(categories, type=pa.string())
        )
    if not (
        pa.types.is_string(str_arr.type)
        or pa.types.is_large_string(str_arr.type)
        or pa.types.is_string_view(str_arr.type)
    ):
        msg = f"Expected string values for dtype='category', got {str_arr.type}"
        raise ValueError(msg)
    if pa.types.is_large_string(str_arr.type) or pa.types.is_string_view(str_arr.type):
        str_arr = pc.cast(str_arr, pa.string())
    cat_arr = pa.array(categories, type=pa.string())
    indices = pc.index_in(str_arr, value_set=cat_arr)
    if indices.null_count != str_arr.null_count:
        msg = "Array contains category labels outside declared categories"
        raise ValueError(msg)
    return pa.DictionaryArray.from_arrays(indices, cat_arr)


def _coerce_arrow_leaf(
    leaf: pa.Array, dtype: ArrayDType, categories: tuple[str, ...] | None
) -> pa.Array:
    if dtype == "category":
        assert categories is not None
        if isinstance(leaf, pa.DictionaryArray):
            if (
                pa.types.is_int32(leaf.indices.type)
                and leaf.dictionary.null_count == 0
                and leaf.dictionary.to_pylist() == list(categories)
            ):
                return leaf
            decoded = leaf.dictionary_decode()
            return _encode_category_array(decoded, categories)
        return _encode_category_array(leaf, categories)

    target = _ARROW_SCALAR_TYPES[dtype]
    if leaf.type == target:
        return leaf
    if pa.types.is_null(leaf.type):
        return pa.nulls(len(leaf), type=target)
    if dtype in ("float32", "float64"):
        if not (pa.types.is_floating(leaf.type) or pa.types.is_integer(leaf.type)):
            msg = f"Cannot convert Arrow type {leaf.type} to {dtype}"
            raise ValueError(msg)
        return pc.cast(leaf, target, safe=True)
    if dtype in ("int32", "int64"):
        if not pa.types.is_integer(leaf.type):
            msg = f"Cannot convert Arrow type {leaf.type} to {dtype}"
            raise ValueError(msg)
        return pc.cast(leaf, target, safe=True)
    if dtype == "bool":
        if not pa.types.is_boolean(leaf.type):
            msg = f"Cannot convert Arrow type {leaf.type} to bool"
            raise ValueError(msg)
        return leaf
    if not (
        pa.types.is_string(leaf.type)
        or pa.types.is_large_string(leaf.type)
        or pa.types.is_string_view(leaf.type)
    ):
        msg = f"Cannot convert Arrow type {leaf.type} to string"
        raise ValueError(msg)
    return pc.cast(leaf, pa.string())


def _coerce_arrow_column(
    col: pa.Array | pa.ChunkedArray,
    n_entries: int,
    value_shape: tuple[int, ...],
    dtype: ArrayDType,
    categories: tuple[str, ...] | None,
) -> pa.Array:
    arr = col.combine_chunks() if isinstance(col, pa.ChunkedArray) else col
    if not value_shape:
        if len(arr) != n_entries:
            msg = f"Expected {n_entries} entries, got {len(arr)}"
            raise ValueError(msg)
        return _coerce_arrow_leaf(arr, dtype, categories)

    leaf_count = n_entries * math.prod(value_shape)
    if isinstance(arr.type, pa.FixedSizeListType):
        if len(arr) != n_entries:
            msg = f"Expected {n_entries} entries, got {len(arr)}"
            raise ValueError(msg)
        return _rebuild_fixed_size_list(arr, value_shape, dtype, categories)

    if len(arr) != leaf_count:
        msg = f"Expected {leaf_count} flattened leaf values, got {len(arr)}"
        raise ValueError(msg)
    leaf = _coerce_arrow_leaf(arr, dtype, categories)
    return _wrap_fixed_size_lists(leaf, value_shape)


def _rebuild_fixed_size_list(
    arr: pa.Array,
    value_shape: tuple[int, ...],
    dtype: ArrayDType,
    categories: tuple[str, ...] | None,
) -> pa.Array:
    if not value_shape:
        return _coerce_arrow_leaf(arr, dtype, categories)
    if not isinstance(arr, pa.FixedSizeListArray):
        msg = f"Expected FixedSizeListArray matching value_shape {value_shape}"
        raise ValueError(msg)
    dim = value_shape[0]
    if arr.type.list_size != dim:
        msg = (
            f"FixedSizeListArray size {arr.type.list_size} "
            f"does not match value_shape dimension {dim}"
        )
        raise ValueError(msg)
    start = arr.offset * dim
    child_len = len(arr) * dim
    child = _rebuild_fixed_size_list(
        arr.values.slice(start, child_len), value_shape[1:], dtype, categories
    )
    if arr.null_count == 0:
        return pa.FixedSizeListArray.from_arrays(child, dim)
    valid_buf = arr.is_valid().buffers()[1]
    return pa.Array.from_buffers(
        pa.list_(child.type, dim),
        len(arr),
        [valid_buf],
        null_count=arr.null_count,
        children=[child],
    )


def _coerce_array_like(
    values: Any,
    expected_shape: tuple[int, ...],
    value_shape: tuple[int, ...],
    dtype: ArrayDType,
    categories: tuple[str, ...] | None,
) -> pa.Array:
    actual_shape = tuple(values.shape)
    if actual_shape != expected_shape:
        msg = (
            f"Array shape {actual_shape} does not match expected shape {expected_shape}"
        )
        raise ValueError(msg)

    has_mask = hasattr(values, "mask") and hasattr(values, "data")
    raw_data = values.data if has_mask else values
    kind = getattr(raw_data.dtype, "kind", None)
    _check_ndarray_kind(kind, dtype)

    total_leaves = math.prod(expected_shape)
    target_leaf = pa.string() if dtype == "category" else _ARROW_SCALAR_TYPES[dtype]

    if total_leaves == 0:
        leaf = pa.array([], type=target_leaf)
    elif has_mask:
        raw_mask = values.mask
        mask_shape = getattr(raw_mask, "shape", None)
        if mask_shape == ():
            if bool(raw_mask):
                leaf = pa.nulls(total_leaves, type=target_leaf)
            else:
                leaf = _ndarray_to_arrow_leaf(raw_data, None, target_leaf, dtype)
        else:
            if mask_shape is None or tuple(mask_shape) != expected_shape:
                msg = "MaskedArray mask shape does not match data shape"
                raise ValueError(msg)
            leaf = _ndarray_to_arrow_leaf(
                raw_data, raw_mask.ravel(order="C"), target_leaf, dtype
            )
    else:
        leaf = _ndarray_to_arrow_leaf(raw_data, None, target_leaf, dtype)

    if dtype == "category":
        assert categories is not None
        leaf = _encode_category_array(leaf, categories)
    return _wrap_fixed_size_lists(leaf, value_shape) if value_shape else leaf


def _check_ndarray_kind(kind: str | None, dtype: ArrayDType) -> None:
    allowed: dict[str, set[str]] = {
        "float32": {"f", "i", "u"},
        "float64": {"f", "i", "u"},
        "int32": {"i", "u"},
        "int64": {"i", "u"},
        "bool": {"b"},
        "string": {"U", "O"},
        "category": {"U", "O"},
    }
    if kind not in allowed[dtype]:
        msg = f"Incompatible array dtype kind {kind!r} for target dtype {dtype!r}"
        raise ValueError(msg)


def _ndarray_to_arrow_leaf(
    raw_data: Any,
    flat_mask: Any,
    target_leaf: pa.DataType,
    dtype: ArrayDType,
) -> pa.Array:
    flat = raw_data.ravel(order="C")
    if getattr(flat.dtype, "kind", None) == "O":
        for item in flat.tolist():
            if item is not None and not isinstance(item, str):
                msg = f"Object array for dtype={dtype!r} must contain only str or None"
                raise ValueError(msg)
    return pa.array(flat, type=target_leaf, mask=flat_mask)


def _flatten_outer_python_sequence(
    values: Any, outer_shape: tuple[int, ...]
) -> list[Any]:
    if not outer_shape:
        return [values]
    if not isinstance(values, (list, tuple)):
        msg = f"Expected sequence for shape {outer_shape}, got {type(values).__name__}"
        raise ValueError(msg)
    if len(values) != outer_shape[0]:
        msg = (
            f"Sequence length {len(values)} does not match axis length {outer_shape[0]}"
        )
        raise ValueError(msg)
    if len(outer_shape) == 1:
        return list(values)
    result: list[Any] = []
    for item in values:
        result.extend(_flatten_outer_python_sequence(item, outer_shape[1:]))
    return result


def _validate_and_normalize_entry_sequence(
    entry: Any,
    value_shape: tuple[int, ...],
    dtype: ArrayDType,
    categories: tuple[str, ...] | None,
) -> Any:
    if entry is None:
        return None
    if not value_shape:
        return entry
    if not isinstance(entry, (list, tuple)) or len(entry) != value_shape[0]:
        msg = f"Value entry must be None or sequence matching value_shape {value_shape}"
        raise ValueError(msg)
    if len(value_shape) == 1:
        # Validate leaf scalar types cleanly before pa.array(..., FixedSizeList)
        for item in entry:
            _validate_python_leaf_item(item, dtype, categories)
        return list(entry)
    return [
        _validate_and_normalize_entry_sequence(sub, value_shape[1:], dtype, categories)
        for sub in entry
    ]


def _validate_python_leaf_item(
    item: Any, dtype: ArrayDType, categories: tuple[str, ...] | None
) -> None:
    if item is None:
        return
    if dtype in ("int32", "int64"):
        if isinstance(item, (bool, float)) or not isinstance(item, int):
            msg = f"Values for dtype={dtype!r} must be integers or None"
            raise ValueError(msg)
    elif dtype in ("float32", "float64"):
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            msg = f"Values for dtype={dtype!r} must be numbers or None"
            raise ValueError(msg)
    elif dtype == "bool":
        if not isinstance(item, bool):
            msg = "Values for dtype='bool' must be booleans or None"
            raise ValueError(msg)
    elif dtype == "string":
        if not isinstance(item, str):
            msg = "Values for dtype='string' must be strings or None"
            raise ValueError(msg)
    elif dtype == "category":
        if not isinstance(item, str):
            msg = f"Category values must be strings or None, got {type(item).__name__}"
            raise ValueError(msg)
        if categories is None or item not in categories:
            msg = f"Category value {item!r} is outside declared categories"
            raise ValueError(msg)


def _is_flat_python_sequence(values: Sequence[Any], expected_leaves: int) -> bool:
    if len(values) != expected_leaves:
        return False
    return not any(isinstance(item, (list, tuple)) for item in values)


def _coerce_python_values(
    values: Any,
    outer_shape: tuple[int, ...],
    value_shape: tuple[int, ...],
    dtype: ArrayDType,
    categories: tuple[str, ...] | None,
) -> pa.Array:
    n_entries = math.prod(outer_shape)
    expected_leaves = n_entries * math.prod(value_shape)

    if not outer_shape and not value_shape:
        if isinstance(values, (list, tuple)):
            if len(values) != 1:
                msg = f"Expected 1 scalar value for 0-D array, got {len(values)}"
                raise ValueError(msg)
            return _coerce_leaf_sequence(list(values), dtype, categories)
        return _coerce_leaf_sequence([values], dtype, categories)

    if isinstance(values, (list, tuple)):
        if expected_leaves == 0 and len(values) == 0 and outer_shape[0] != 0:
            # Flat empty sequence [] for zero-sized arrays like (2, 0).
            entries: list[Any] = []
            if not value_shape:
                return _coerce_leaf_sequence(entries, dtype, categories)
            return pa.array([], type=_target_arrow_type(dtype, value_shape, categories))

        if (len(outer_shape) + len(value_shape)) > 1 and _is_flat_python_sequence(
            values, expected_leaves
        ):
            leaf = _coerce_leaf_sequence(values, dtype, categories)
            return _wrap_fixed_size_lists(leaf, value_shape) if value_shape else leaf

    entries = _flatten_outer_python_sequence(values, outer_shape)
    if not value_shape:
        return _coerce_leaf_sequence(entries, dtype, categories)

    normalized = [
        _validate_and_normalize_entry_sequence(entry, value_shape, dtype, categories)
        for entry in entries
    ]
    return pa.array(normalized, type=_target_arrow_type(dtype, value_shape, categories))


def _coerce_values(
    values: Any,
    outer_shape: tuple[int, ...],
    value_shape: tuple[int, ...],
    dtype: ArrayDType,
    categories: tuple[str, ...] | None,
) -> pa.Array:
    n_entries = math.prod(outer_shape)
    expected_shape = (*outer_shape, *value_shape)
    if isinstance(values, pl.Series):
        return _coerce_arrow_column(
            values.to_arrow(), n_entries, value_shape, dtype, categories
        )
    if isinstance(values, (pa.Array, pa.ChunkedArray)):
        return _coerce_arrow_column(values, n_entries, value_shape, dtype, categories)
    if _is_array_like(values):
        return _coerce_array_like(
            values, expected_shape, value_shape, dtype, categories
        )
    return _coerce_python_values(values, outer_shape, value_shape, dtype, categories)


def _canonical_tuple(idx: tuple[int, ...], symmetry: ArraySymmetry) -> tuple[int, ...]:
    if symmetry == "unordered":
        return tuple(sorted(idx))
    if symmetry == "reversal_invariant":
        rev = idx[::-1]
        return idx if idx <= rev else rev
    return idx


def _coerce_and_canonicalize_sparse_indices(
    indices: Any,
    shape: tuple[int, ...],
    symmetry: ArraySymmetry,
) -> tuple[list[tuple[int, ...]], list[int] | None]:
    n_body = len(shape)
    if _is_array_like(indices):
        if len(indices.shape) != 2 or indices.shape[1] != n_body:
            msg = f"Sparse indices array must have shape (nnz, {n_body})"
            raise ValueError(msg)
        if getattr(indices.dtype, "kind", None) not in {"i", "u"}:
            msg = "Sparse indices array must have an integer dtype"
            raise ValueError(msg)
        rows_raw = indices.tolist()
    elif isinstance(indices, (list, tuple)):
        rows_raw = list(indices)
    else:
        msg = "Sparse indices must be a sequence of tuples/lists or a 2-D integer array"
        raise ValueError(msg)

    seen: set[tuple[int, ...]] = set()
    canonical_rows: list[tuple[tuple[int, ...], int]] = []
    for pos, row in enumerate(rows_raw):
        if not isinstance(row, (list, tuple)) or len(row) != n_body:
            msg = f"Sparse index row at position {pos} must have length {n_body}"
            raise ValueError(msg)
        coords: list[int] = []
        for d, val in enumerate(row):
            if isinstance(val, bool) or not isinstance(val, int):
                msg = (
                    f"Sparse index element must be an integer, got {type(val).__name__}"
                )
                raise ValueError(msg)
            if not (0 <= val < shape[d]):
                msg = f"Sparse index {val} at axis {d} out of bounds [0, {shape[d]})"
                raise ValueError(msg)
            coords.append(val)
        canon = _canonical_tuple(tuple(coords), symmetry)
        if canon in seen:
            msg = f"Duplicate sparse index tuple under symmetry={symmetry!r}: {canon}"
            raise ValueError(msg)
        seen.add(canon)
        canonical_rows.append((canon, pos))

    sorted_rows = sorted(canonical_rows, key=lambda item: item[0])
    sorted_indices = [item[0] for item in sorted_rows]
    permutation = [item[1] for item in sorted_rows]
    if permutation == list(range(len(sorted_rows))):
        return sorted_indices, None
    return sorted_indices, permutation


def _encode_ipc_stream(table: pa.Table) -> bytes:
    sink = pa.BufferOutputStream()
    arrays = [table.column(name).combine_chunks() for name in table.column_names]
    batch = pa.RecordBatch.from_arrays(arrays, schema=table.schema)
    with ipc.new_stream(sink, table.schema) as writer:
        writer.write_batch(batch)
    return cast(bytes, sink.getvalue().to_pybytes())


def _read_ipc_table(payload: bytes) -> pa.Table:
    with ipc.open_stream(pa.py_buffer(payload)) as reader:
        return reader.read_all().combine_chunks()


def _validate_arrow_table(
    table: pa.Table,
    *,
    layout: ArrayLayout,
    n_body: int,
    shape: tuple[int, ...],
    value_shape: tuple[int, ...],
    dtype: ArrayDType,
    categories: tuple[str, ...] | None,
    symmetry: ArraySymmetry,
) -> None:
    if layout == "dense":
        expected_cols = ["values"]
        if table.column_names != expected_cols:
            msg = f"Dense payload columns must be {expected_cols}, got {table.column_names}"
            raise ValueError(msg)
        expected_rows = math.prod(shape)
        if table.num_rows != expected_rows:
            msg = f"Dense payload row count {table.num_rows} != {expected_rows}"
            raise ValueError(msg)
    else:
        expected_cols = [*(f"i{d}" for d in range(n_body)), "values"]
        if table.column_names != expected_cols:
            msg = f"Sparse payload columns must be {expected_cols}, got {table.column_names}"
            raise ValueError(msg)
        for d in range(n_body):
            idx_col = table.column(f"i{d}").combine_chunks()
            if not pa.types.is_int32(idx_col.type) or idx_col.null_count != 0:
                msg = f"Sparse index column 'i{d}' must be non-null int32"
                raise ValueError(msg)

    values_col = table.column("values").combine_chunks()
    _validate_values_arrow_column(values_col, value_shape, dtype, categories)

    if layout == "sparse":
        _validate_sparse_indices_table(table, n_body, shape, symmetry)
    elif symmetry != "ordered":
        _validate_dense_symmetry(values_col, shape, value_shape, dtype, symmetry)


def _validate_values_arrow_column(
    col: pa.Array,
    value_shape: tuple[int, ...],
    dtype: ArrayDType,
    categories: tuple[str, ...] | None,
) -> None:
    current = col
    for dim in value_shape:
        if (
            not isinstance(current, pa.FixedSizeListArray)
            or current.type.list_size != dim
        ):
            msg = f"Values column does not match value_shape {value_shape}"
            raise ValueError(msg)
        start = current.offset * dim
        child_len = len(current) * dim
        if len(current.values) < start + child_len:
            msg = "Corrupt FixedSizeListArray child buffer length"
            raise ValueError(msg)
        current = current.values.slice(start, child_len)

    if dtype == "category":
        assert categories is not None
        if not isinstance(current, pa.DictionaryArray) or not pa.types.is_int32(
            current.indices.type
        ):
            msg = "Categorical values column must be int32 DictionaryArray"
            raise ValueError(msg)
        if not pa.types.is_string(current.dictionary.type):
            msg = "Categorical dictionary must have string values"
            raise ValueError(msg)
        if current.dictionary.null_count != 0 or current.dictionary.to_pylist() != list(
            categories
        ):
            msg = "Categorical dictionary does not match declared categories"
            raise ValueError(msg)
        if current.indices.null_count < len(current):
            minmax = pc.min_max(current.indices).as_py()
            if minmax["min"] < 0 or minmax["max"] >= len(categories):
                msg = "Categorical index out of dictionary bounds"
                raise ValueError(msg)
    elif current.type != _ARROW_SCALAR_TYPES[dtype]:
        msg = (
            f"Values leaf type {current.type} does not match expected "
            f"{_ARROW_SCALAR_TYPES[dtype]}"
        )
        raise ValueError(msg)


def _validate_sparse_indices_table(
    table: pa.Table,
    n_body: int,
    shape: tuple[int, ...],
    symmetry: ArraySymmetry,
) -> None:
    if table.num_rows == 0:
        return
    idx_lists = [table.column(f"i{d}").to_pylist() for d in range(n_body)]
    prev: tuple[int, ...] | None = None
    for row_idx in range(table.num_rows):
        tup = tuple(idx_lists[d][row_idx] for d in range(n_body))
        for d, val in enumerate(tup):
            if not (0 <= val < shape[d]):
                msg = f"Sparse index {val} at axis {d} out of bounds [0, {shape[d]})"
                raise ValueError(msg)
        if tup != _canonical_tuple(tup, symmetry):
            msg = (
                f"Sparse index tuple {tup} is not canonical under symmetry={symmetry!r}"
            )
            raise ValueError(msg)
        if prev is not None and prev >= tup:
            msg = "Sparse indices must be strictly increasing (sorted and unique)"
            raise ValueError(msg)
        prev = tup


def _validate_dense_symmetry(
    col: pa.Array,
    shape: tuple[int, ...],
    value_shape: tuple[int, ...],
    dtype: ArrayDType,
    symmetry: ArraySymmetry,
) -> None:
    n_entries = math.prod(shape)
    if n_entries == 0:
        return
    outer_valid, leaf_valid, leaf = _extract_leaf_and_validity(col, value_shape)
    leaf_per_entry = math.prod(value_shape) if value_shape else 1
    outer_flags = outer_valid.to_pylist()

    strides = [1] * len(shape)
    for d in range(len(shape) - 2, -1, -1):
        strides[d] = strides[d + 1] * shape[d + 1]

    if dtype == "string":
        leaf_flags = leaf_valid.to_pylist()
        leaf_vals = leaf.to_pylist()
        for idx in itertools.product(*(range(dim) for dim in shape)):
            canon = _canonical_tuple(idx, symmetry)
            if idx == canon:
                continue
            pos = sum(i * s for i, s in zip(idx, strides, strict=True))
            cpos = sum(i * s for i, s in zip(canon, strides, strict=True))
            if outer_flags[pos] != outer_flags[cpos]:
                msg = f"Dense array violates symmetry={symmetry!r} at {idx}"
                raise ValueError(msg)
            p_start = pos * leaf_per_entry
            c_start = cpos * leaf_per_entry
            for k in range(leaf_per_entry):
                if leaf_flags[p_start + k] != leaf_flags[c_start + k] or (
                    leaf_flags[p_start + k]
                    and leaf_vals[p_start + k] != leaf_vals[c_start + k]
                ):
                    msg = f"Dense array violates symmetry={symmetry!r} at {idx}"
                    raise ValueError(msg)
        return

    itemsize = 1 if dtype == "bool" else 8 if dtype in ("float64", "int64") else 4
    entry_bytes = itemsize * leaf_per_entry
    raw_bytes = _canonical_leaf_bytes(leaf, leaf_valid, dtype)
    leaf_flags = leaf_valid.to_pylist() if leaf_valid.false_count > 0 else None

    for idx in itertools.product(*(range(dim) for dim in shape)):
        canon = _canonical_tuple(idx, symmetry)
        if idx == canon:
            continue
        pos = sum(i * s for i, s in zip(idx, strides, strict=True))
        cpos = sum(i * s for i, s in zip(canon, strides, strict=True))
        if outer_flags[pos] != outer_flags[cpos]:
            msg = f"Dense array violates symmetry={symmetry!r} at {idx}"
            raise ValueError(msg)
        if leaf_flags is not None:
            p_start = pos * leaf_per_entry
            c_start = cpos * leaf_per_entry
            if (
                leaf_flags[p_start : p_start + leaf_per_entry]
                != leaf_flags[c_start : c_start + leaf_per_entry]
            ):
                msg = f"Dense array violates symmetry={symmetry!r} at {idx}"
                raise ValueError(msg)
        if (
            raw_bytes[pos * entry_bytes : (pos + 1) * entry_bytes]
            != raw_bytes[cpos * entry_bytes : (cpos + 1) * entry_bytes]
        ):
            msg = f"Dense array violates symmetry={symmetry!r} at {idx}"
            raise ValueError(msg)


def _extract_leaf_and_validity(
    col: pa.Array, value_shape: tuple[int, ...]
) -> tuple[pa.BooleanArray, pa.BooleanArray, pa.Array]:
    outer_valid = cast("pa.BooleanArray", col.is_valid())
    if not value_shape:
        return outer_valid, outer_valid, col

    current = col
    ancestor_valid: pa.BooleanArray | None = None
    for dim in value_shape:
        if not isinstance(current, pa.FixedSizeListArray):
            msg = "Expected FixedSizeListArray matching value_shape"
            raise ValueError(msg)
        if current.type.list_size != dim:
            msg = (
                f"FixedSizeListArray size {current.type.list_size} "
                f"does not match value_shape dimension {dim}"
            )
            raise ValueError(msg)
        cur_valid = cast("pa.BooleanArray", current.is_valid())
        if ancestor_valid is not None:
            cur_valid = cast("pa.BooleanArray", pc.and_(cur_valid, ancestor_valid))
        if cur_valid.false_count > 0:
            expanded = [v for v in cur_valid.to_pylist() for _ in range(dim)]
            ancestor_valid = pa.array(expanded, type=pa.bool_())
        else:
            ancestor_valid = None
        start = current.offset * dim
        child_len = len(current) * dim
        if len(current.values) < start + child_len:
            msg = "Corrupt FixedSizeListArray child buffer length"
            raise ValueError(msg)
        current = current.values.slice(start, child_len)

    leaf_valid = cast("pa.BooleanArray", current.is_valid())
    if ancestor_valid is not None:
        leaf_valid = cast("pa.BooleanArray", pc.and_(leaf_valid, ancestor_valid))
    return outer_valid, leaf_valid, current


def _validity_bitmap_bytes(valid: pa.BooleanArray) -> bytes:
    n = len(valid)
    if n == 0:
        return b""
    buf = valid.buffers()[1]
    nbytes = (n + 7) // 8
    raw = bytearray(memoryview(buf)[:nbytes])
    rem = n % 8
    if rem:
        raw[-1] &= (1 << rem) - 1
    return bytes(raw)


def _as_unmasked_array(arr: pa.Array, target_type: pa.DataType) -> pa.Array:
    n = len(arr)
    if n == 0:
        return pa.array([], type=target_type)
    data_buf = arr.buffers()[1]
    if data_buf is None:
        fill = False if pa.types.is_boolean(target_type) else 0
        return pa.repeat(pa.scalar(fill, target_type), n)
    return pa.Array.from_buffers(
        target_type, n, [None, data_buf], null_count=0, offset=arr.offset
    )


def _fixed_buffer_bytes(arr: pa.Array, itemsize: int) -> bytes:
    n = len(arr)
    if n == 0:
        return b""
    data_buf = arr.buffers()[1]
    raw = memoryview(data_buf)[
        arr.offset * itemsize : (arr.offset + n) * itemsize
    ].tobytes()
    if sys.byteorder != "little" and itemsize > 1:
        fmt = "<" + ("I" if itemsize == 4 else "Q") * n
        native_fmt = "=" + ("I" if itemsize == 4 else "Q") * n
        return struct.pack(fmt, *struct.unpack(native_fmt, raw))
    return raw


def _int32_buffer_bytes(col: pa.Array) -> bytes:
    return _fixed_buffer_bytes(col, 4)


def _canonical_float_bits(
    leaf: pa.Array,
    leaf_valid: pa.BooleanArray,
    has_nulls: bool,
    *,
    uint_type: pa.DataType,
    itemsize: int,
    neg_zero: int,
    abs_mask: int,
    inf_bits: int,
    canon_nan: int,
) -> bytes:
    uint_arr = _as_unmasked_array(leaf, uint_type)
    is_nz = pc.equal(uint_arr, pa.scalar(neg_zero, uint_type))
    is_nan = pc.greater(
        pc.bit_wise_and(uint_arr, pa.scalar(abs_mask, uint_type)),
        pa.scalar(inf_bits, uint_type),
    )
    out: pa.Array = uint_arr
    if pc.any(is_nz).as_py():
        out = pc.if_else(is_nz, pa.scalar(0, uint_type), out)
    if pc.any(is_nan).as_py():
        out = pc.if_else(is_nan, pa.scalar(canon_nan, uint_type), out)
    if has_nulls:
        out = pc.if_else(leaf_valid, out, pa.scalar(0, uint_type))
    return _fixed_buffer_bytes(out, itemsize)


def _canonical_leaf_bytes(
    leaf: pa.Array, leaf_valid: pa.BooleanArray, dtype: ArrayDType
) -> bytes:
    n = len(leaf)
    if n == 0:
        return b""

    has_nulls = leaf_valid.false_count > 0
    if dtype == "float32":
        return _canonical_float_bits(
            leaf,
            leaf_valid,
            has_nulls,
            uint_type=pa.uint32(),
            itemsize=4,
            neg_zero=_F32_NEG_ZERO,
            abs_mask=0x7FFFFFFF,
            inf_bits=0x7F800000,
            canon_nan=_CANONICAL_F32_NAN,
        )

    if dtype == "float64":
        return _canonical_float_bits(
            leaf,
            leaf_valid,
            has_nulls,
            uint_type=pa.uint64(),
            itemsize=8,
            neg_zero=_F64_NEG_ZERO,
            abs_mask=0x7FFFFFFFFFFFFFFF,
            inf_bits=0x7FF0000000000000,
            canon_nan=_CANONICAL_F64_NAN,
        )

    if dtype in ("int32", "int64"):
        out = _as_unmasked_array(leaf, leaf.type)
        if has_nulls:
            out = pc.if_else(leaf_valid, out, pa.scalar(0, leaf.type))
        return _fixed_buffer_bytes(out, 4 if dtype == "int32" else 8)

    if dtype == "bool":
        out = _as_unmasked_array(leaf, pa.bool_())
        if has_nulls:
            out = pc.if_else(leaf_valid, out, pa.scalar(False, pa.bool_()))
        u8 = pc.cast(out, pa.uint8())
        return _fixed_buffer_bytes(u8, 1)

    if dtype == "category":
        assert isinstance(leaf, pa.DictionaryArray)
        out = _as_unmasked_array(leaf.indices, pa.int32())
        if has_nulls:
            out = pc.if_else(leaf_valid, out, pa.scalar(0, pa.int32()))
        return _fixed_buffer_bytes(out, 4)

    valid_list = leaf_valid.to_pylist()
    str_list = leaf.to_pylist()
    chunks: list[bytes] = []
    for is_v, text in zip(valid_list, str_list, strict=True):
        if is_v:
            encoded = text.encode("utf-8")
            chunks.append(struct.pack("<Q", len(encoded)))
            chunks.append(encoded)
    return b"".join(chunks)


def _arrow_to_numpy(
    col: pa.Array,
    *,
    target_shape: tuple[int, ...],
    value_shape: tuple[int, ...],
    dtype: ArrayDType,
    masked: bool,
    copy: bool,
) -> np.ndarray | np_ma.MaskedArray:
    import numpy as np

    _, leaf_valid, leaf = _extract_leaf_and_validity(col, value_shape)
    has_nulls = leaf_valid.false_count > 0
    if has_nulls and not masked:
        msg = (
            "Array contains null values; pass masked=True to preserve "
            "Arrow validity separately from NaN"
        )
        raise ValueError(msg)

    if dtype in ("string", "category"):
        data_1d = np.asarray(leaf.to_numpy(zero_copy_only=False), dtype=object)
        if has_nulls:
            # Ensure masked object slots are None even when ancestor FSL masked them.
            data_1d = data_1d.copy()
            valid_mask = np.asarray(
                leaf_valid.to_numpy(zero_copy_only=False), dtype=bool
            )
            data_1d[~valid_mask] = None
    else:
        unmasked = _as_unmasked_array(leaf, leaf.type) if has_nulls else leaf
        data_1d = unmasked.to_numpy(zero_copy_only=False)

    data = data_1d.reshape(target_shape)
    if copy:
        data = data.copy()

    if not masked:
        return data

    if len(leaf_valid) == 0:
        mask = np.empty(target_shape, dtype=bool)
    else:
        mask = np.logical_not(leaf_valid.to_numpy(zero_copy_only=False)).reshape(
            target_shape
        )
        if copy:
            mask = mask.copy()
    return np.ma.MaskedArray(data, mask=mask)
