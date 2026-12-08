"""Comprehensive unit tests for ArrayAxis, ArrayArtifact, and ArrayTypeDef."""

from __future__ import annotations

import contextlib
import json
import math
import os
import struct
import subprocess
import sys
from enum import StrEnum
from pathlib import Path
from typing import ClassVar

import numpy as np
import polars as pl
import pyarrow as pa
import pytest
from pyarrow import ipc
from pydantic import Field, ValidationError

from artisan.composites.base.compiler import compile_definition
from artisan.errors import ArtifactIntegrityError
from artisan.execution import run_operation
from artisan.execution.inputs.local_context import capture_local_context
from artisan.operations.base import OperationDefinition
from artisan.schemas import (
    ArrayArtifact,
    ArrayAxis,
    ArtifactResult,
    ArtifactTypeDef,
    ArtifactTypes,
    InputSpec,
    MetricArtifact,
    OutputSpec,
    PostprocessInput,
    PreprocessInput,
    resolve_array_references,
)
from artisan.schemas.provenance.occurrence import (
    OccurrenceAddress,
    ReferenceContext,
    RequiredReference,
)
from artisan.schemas.specs.input_models import FrozenInputContext


def _axis(
    entity_type: str = "residue",
    length: int = 3,
    *,
    name: str | None = None,
    subject_id: str | None = None,
    coords: dict[str, list[object]] | None = None,
) -> ArrayAxis:
    return ArrayAxis(
        entity_type=entity_type,
        length=length,
        name=name,
        subject_id=subject_id,
        coords=coords or {},
    )


def _subject(label: str = "s1") -> MetricArtifact:
    return MetricArtifact.draft({"label": label}, f"{label}.json", 0).finalize()


class TestRegistrationAndIdOnly:
    def test_builtin_array_type_registered(self) -> None:
        assert ArtifactTypes.ARRAY == "array"
        assert "array" in ArtifactTypes
        defn = ArtifactTypeDef.get("array")
        assert defn.key == "array"
        assert defn.table_path == "artifacts/arrays"
        assert defn.model is ArrayArtifact
        assert defn.reference_policy() is resolve_array_references

    def test_id_only_reference_contract(self) -> None:
        ref = ArrayArtifact(artifact_id="a" * 32, artifact_type="array")
        assert not ref.is_hydrated
        assert ref.is_finalized
        assert ref.finalize() is ref
        with pytest.raises(ArtifactIntegrityError, match="ID-only"):
            ref.to_row()
        with pytest.raises(ValueError, match="not hydrated"):
            ref.to_arrow()
        with pytest.raises(ValueError, match="not hydrated"):
            ref.to_polars()
        with pytest.raises(ValueError, match="not hydrated"):
            ref.to_numpy()
        with pytest.raises(ValueError, match="not hydrated"):
            ref.to_coo()

        unfinalized = ArrayArtifact()
        assert not unfinalized.is_hydrated
        with pytest.raises(ValueError, match="not hydrated"):
            unfinalized.finalize()


class TestOrdersAndLayouts:
    def test_dense_order_0_scalar_and_vector(self) -> None:
        scalar = ArrayArtifact.draft_dense(
            "energy", -42.5, [], dtype="float64", original_name="energy.arrow"
        ).finalize()
        assert scalar.n_body == 0
        assert scalar.shape == ()
        assert scalar.value_shape == ()
        arr = scalar.to_numpy()
        assert arr.shape == ()
        assert float(arr) == -42.5

        vec = ArrayArtifact.draft_dense(
            "com",
            [1.0, 2.0, 3.0],
            [],
            dtype="float32",
            value_shape=(3,),
            original_name="com.arrow",
        ).finalize()
        assert vec.n_body == 0
        assert vec.shape == ()
        assert vec.value_shape == (3,)
        assert vec.to_numpy().shape == (3,)
        np.testing.assert_allclose(vec.to_numpy(), [1.0, 2.0, 3.0])

        restored = ArrayArtifact.from_row(vec.to_row())
        assert restored.artifact_id == vec.artifact_id
        np.testing.assert_allclose(restored.to_numpy(), [1.0, 2.0, 3.0])

    @pytest.mark.parametrize("n_body", [1, 2, 3, 4, 5])
    def test_dense_and_sparse_orders_1_to_5(self, n_body: int) -> None:
        shape = tuple(2 if d % 2 == 0 else 3 for d in range(n_body))
        axes = [_axis(f"ax{d}", length) for d, length in enumerate(shape)]
        total = math.prod(shape)
        dense_vals = np.arange(total, dtype=np.float32).reshape(shape)
        dense = ArrayArtifact.draft_dense(
            f"dense_{n_body}",
            dense_vals,
            axes,
            dtype="float32",
            original_name=f"d{n_body}.arrow",
        ).finalize()
        assert dense.n_body == n_body
        assert dense.shape == shape
        np.testing.assert_array_equal(dense.to_numpy(), dense_vals)
        restored_dense = ArrayArtifact.from_row(dense.to_row())
        np.testing.assert_array_equal(restored_dense.to_numpy(), dense_vals)

        idx = [tuple(0 for _ in range(n_body)), tuple(s - 1 for s in shape)]
        sparse_vals = [1.5, 2.5]
        sparse = ArrayArtifact.draft_sparse(
            f"sparse_{n_body}",
            idx,
            sparse_vals,
            axes,
            dtype="float64",
            original_name=f"s{n_body}.arrow",
        ).finalize()
        assert sparse.n_body == n_body
        coo_idx, coo_vals = sparse.to_coo()
        assert coo_idx.shape == (2, n_body)
        assert coo_idx.dtype == np.int32
        np.testing.assert_array_equal(coo_vals, np.array(sparse_vals, dtype=np.float64))
        restored_sparse = ArrayArtifact.from_row(sparse.to_row())
        r_idx, r_vals = restored_sparse.to_coo()
        np.testing.assert_array_equal(r_idx, coo_idx)
        np.testing.assert_array_equal(r_vals, coo_vals)

    def test_sparse_rejects_n_body_zero(self) -> None:
        with pytest.raises(ValueError, match="n_body >= 1"):
            ArrayArtifact.draft_sparse(
                "bad", [], [], [], dtype="float32", original_name="bad.arrow"
            )

    def test_zero_length_dense_and_empty_sparse(self) -> None:
        axes = [_axis("residue", 0), _axis("atom", 4)]
        dense = ArrayArtifact.draft_dense(
            "empty_dense", [], axes, dtype="float32", original_name="ed.arrow"
        ).finalize()
        assert dense.to_numpy().shape == (0, 4)
        assert dense.to_polars().height == 0

        axes_2 = [_axis("residue", 3), _axis("atom", 0)]
        dense_inner_zero = ArrayArtifact.draft_dense(
            "empty_inner", [], axes_2, dtype="int32", original_name="ei.arrow"
        ).finalize()
        assert dense_inner_zero.to_numpy().shape == (3, 0)

        sparse = ArrayArtifact.draft_sparse(
            "empty_contacts",
            [],
            [],
            [_axis("residue", 5), _axis("residue", 5)],
            dtype="float32",
            original_name="es.arrow",
        ).finalize()
        idx, vals = sparse.to_coo()
        assert idx.shape == (0, 2)
        assert idx.dtype == np.int32
        assert vals.shape == (0,)
        assert vals.dtype == np.float32

        empty_cat = ArrayArtifact.draft_sparse(
            "empty_cat",
            [],
            [],
            [_axis("residue", 4)],
            dtype="category",
            categories=["helix", "sheet", "loop"],
            original_name="ec.arrow",
        ).finalize()
        df = empty_cat.to_polars()
        assert df.height == 0
        assert df.schema["values"] == pl.Enum(["helix", "sheet", "loop"])
        restored_cat = ArrayArtifact.from_row(empty_cat.to_row())
        assert restored_cat.to_polars().schema["values"] == pl.Enum(
            ["helix", "sheet", "loop"]
        )

    def test_layout_accessors_reject_wrong_layout(self) -> None:
        ax = [_axis("r", 2)]
        dense = ArrayArtifact.draft_dense(
            "d", [1.0, 2.0], ax, dtype="float32", original_name="d.arrow"
        ).finalize()
        sparse = ArrayArtifact.draft_sparse(
            "s", [(0,)], [1.0], ax, dtype="float32", original_name="s.arrow"
        ).finalize()
        with pytest.raises(ValueError, match="dense"):
            sparse.to_numpy()
        with pytest.raises(ValueError, match="sparse"):
            dense.to_coo()


class TestDtypesAndNullability:
    @pytest.mark.parametrize(
        ("dtype", "values", "expected_np_dtype"),
        [
            ("float32", [1.5, -2.5, 0.0], np.float32),
            ("float64", [1.5, -2.5, 0.0], np.float64),
            ("int32", [1, -2, 3], np.int32),
            ("int64", [1, -(2**40), 2**40], np.int64),
            ("bool", [True, False, True], np.bool_),
            ("string", ["alpha", "beta", "gamma"], object),
        ],
    )
    def test_all_primitive_dtypes_roundtrip(
        self, dtype: str, values: list[object], expected_np_dtype: type
    ) -> None:
        ax = [_axis("item", 3)]
        dense = ArrayArtifact.draft_dense(
            "vals",
            values,
            ax,
            dtype=dtype,  # type: ignore[arg-type]
            original_name="vals.arrow",
        ).finalize()
        restored = ArrayArtifact.from_row(dense.to_row())
        arr = restored.to_numpy()
        assert arr.dtype == expected_np_dtype
        assert arr.tolist() == values

        sparse = ArrayArtifact.draft_sparse(
            "vals_s",
            [(2,), (0,)],
            [values[2], values[0]],
            ax,
            dtype=dtype,  # type: ignore[arg-type]
            original_name="vals_s.arrow",
        ).finalize()
        s_restored = ArrayArtifact.from_row(sparse.to_row())
        idx, s_vals = s_restored.to_coo()
        assert idx.tolist() == [[0], [2]]
        assert s_vals.dtype == expected_np_dtype
        assert s_vals.tolist() == [values[0], values[2]]

    def test_category_roundtrip_and_enum_semantics(self) -> None:
        cats = ("helix", "sheet", "loop")
        ax = [_axis("residue", 4)]
        arr = ArrayArtifact.draft_dense(
            "dssp",
            ["loop", None, "helix", "sheet"],
            ax,
            dtype="category",
            categories=cats,
            missing_semantics="unevaluated",
            original_name="dssp.arrow",
        ).finalize()

        restored = ArrayArtifact.from_row(arr.to_row())
        df = restored.to_polars()
        assert df.schema["values"] == pl.Enum(cats)
        assert df["values"].to_list() == ["loop", None, "helix", "sheet"]

        with pytest.raises(ValueError, match="null values"):
            restored.to_numpy()
        ma = restored.to_numpy(masked=True)
        assert isinstance(ma, np.ma.MaskedArray)
        assert ma.mask.tolist() == [False, True, False, False]
        assert ma.data[0] == "loop"
        assert ma.data[2] == "helix"
        assert ma.data[3] == "sheet"

    def test_null_vs_nan_distinction(self) -> None:
        ax = [_axis("residue", 4)]
        arr = ArrayArtifact.draft_dense(
            "bfactor",
            [1.0, None, float("nan"), 4.0],
            ax,
            dtype="float32",
            missing_semantics="nan_undefined",
            original_name="bf.arrow",
        ).finalize()

        with pytest.raises(ValueError, match="null values"):
            arr.to_numpy()

        ma = arr.to_numpy(masked=True)
        assert isinstance(ma, np.ma.MaskedArray)
        assert ma.data.dtype == np.float32
        assert ma.mask.tolist() == [False, True, False, False]
        assert math.isnan(float(ma.data[2]))

        # NaN without nulls is allowed with masked=False
        nan_only = ArrayArtifact.draft_dense(
            "nan_only",
            [1.0, float("nan")],
            [_axis("residue", 2)],
            dtype="float64",
            original_name="nan.arrow",
        ).finalize()
        raw_np = nan_only.to_numpy(masked=False)
        assert raw_np.dtype == np.float64
        assert math.isnan(float(raw_np[1]))

    def test_vector_and_tensor_value_shapes(self) -> None:
        axes = [_axis("residue", 2)]
        # Outer None vs all-leaf None are distinct
        outer_null = ArrayArtifact.draft_dense(
            "vecs",
            [None, [1.0, None, 3.0]],
            axes,
            dtype="float32",
            value_shape=(3,),
            original_name="v.arrow",
        ).finalize()
        leaf_null = ArrayArtifact.draft_dense(
            "vecs",
            [[None, None, None], [1.0, None, 3.0]],
            axes,
            dtype="float32",
            value_shape=(3,),
            original_name="v.arrow",
        ).finalize()
        assert outer_null.artifact_id != leaf_null.artifact_id
        assert outer_null.to_arrow().column("values").to_pylist() == [
            None,
            [1.0, None, 3.0],
        ]
        assert leaf_null.to_arrow().column("values").to_pylist() == [
            [None, None, None],
            [1.0, None, 3.0],
        ]

        ma = outer_null.to_numpy(masked=True)
        assert ma.shape == (2, 3)
        assert ma.mask.tolist() == [[True, True, True], [False, True, False]]

        # Tensor (2, 3) value_shape via MaskedArray and Polars Series
        tensor_ma = np.ma.MaskedArray(
            np.arange(12, dtype=np.float64).reshape(2, 2, 3),
            mask=np.array(
                [
                    [[False, True, False], [False, False, False]],
                    [[True, False, False], [False, False, True]],
                ]
            ),
        )
        tensor_art = ArrayArtifact.draft_dense(
            "frames",
            tensor_ma,
            axes,
            dtype="float64",
            value_shape=(2, 3),
            original_name="frames.arrow",
        ).finalize()
        out_ma = tensor_art.to_numpy(masked=True)
        assert out_ma.shape == (2, 2, 3)
        np.testing.assert_array_equal(out_ma.mask, tensor_ma.mask)
        assert tensor_art.to_polars().schema["values"] == pl.Array(pl.Float64, (2, 3))

    def test_copy_flag_read_only_vs_writable(self) -> None:
        ax = [_axis("x", 3)]
        dense = ArrayArtifact.draft_dense(
            "x", [1.0, 2.0, 3.0], ax, dtype="float32", original_name="x.arrow"
        ).finalize()
        view = dense.to_numpy(copy=False)
        assert not view.flags.writeable
        copied = dense.to_numpy(copy=True)
        assert copied.flags.writeable
        copied[0] = 99.0
        assert dense.to_numpy()[0] == 1.0

        sparse = ArrayArtifact.draft_sparse(
            "xs",
            [(0,), (2,)],
            [10, 20],
            ax,
            dtype="int32",
            original_name="xs.arrow",
        ).finalize()
        _, vals_ro = sparse.to_coo(copy=False)
        assert not vals_ro.flags.writeable
        _, vals_rw = sparse.to_coo(copy=True)
        assert vals_rw.flags.writeable
        vals_rw[0] = 999

        # Masked + copy=True returns writable data buffer
        dense_null = ArrayArtifact.draft_dense(
            "xn", [1.0, None, 3.0], ax, dtype="float32", original_name="xn.arrow"
        ).finalize()
        ma_rw = dense_null.to_numpy(masked=True, copy=True)
        assert ma_rw.data.flags.writeable
        ma_rw.data[0] = 42.0
        assert dense_null.to_numpy(masked=True).data[0] == 1.0

        sparse_null = ArrayArtifact.draft_sparse(
            "xsn",
            [(0,), (2,)],
            [1.0, None],
            ax,
            dtype="float32",
            original_name="xsn.arrow",
        ).finalize()
        _, s_ma_rw = sparse_null.to_coo(masked=True, copy=True)
        assert isinstance(s_ma_rw, np.ma.MaskedArray)
        assert s_ma_rw.data.flags.writeable
        assert s_ma_rw.mask.tolist() == [False, True]

    def test_input_adapter_types_and_dtype_inference(self) -> None:
        ax = [_axis("item", 3)]
        np_arr = np.array([1.0, 2.0, 3.0], dtype=np.float32)
        pa_arr = pa.array([1.0, 2.0, 3.0], type=pa.float32())
        pa_chunked = pa.chunked_array([[1.0], [2.0, 3.0]], type=pa.float32())
        pl_series = pl.Series("v", [1.0, 2.0, 3.0], dtype=pl.Float32)

        ids = {
            ArrayArtifact.draft_dense("v", src, ax, original_name="v.arrow")
            .finalize()
            .artifact_id
            for src in (np_arr, pa_arr, pa_chunked, pl_series)
        }
        assert len(ids) == 1

        # Polars Enum infers category + categories
        enum_s = pl.Series(
            "v", ["loop", "helix", None], dtype=pl.Enum(["helix", "loop"])
        )
        cat_art = ArrayArtifact.draft_dense(
            "ss", enum_s, ax, original_name="ss.arrow"
        ).finalize()
        assert cat_art.dtype == "category"
        assert cat_art.categories == ("helix", "loop")


class TestSymmetryAndValidation:
    def test_sparse_unordered_and_reversal_invariant_canonicalization(self) -> None:
        axes2 = [_axis("res", 4), _axis("res", 4)]
        s_unord = ArrayArtifact.draft_sparse(
            "contacts",
            [(3, 1), (0, 2)],
            [0.8, 0.5],
            axes2,
            dtype="float32",
            symmetry="unordered",
            original_name="c.arrow",
        ).finalize()
        idx, vals = s_unord.to_coo()
        assert idx.tolist() == [[0, 2], [1, 3]]
        assert vals.tolist() == pytest.approx([0.5, 0.8])

        # Equivalent permuted input gives identical ID
        s_unord_equiv = ArrayArtifact.draft_sparse(
            "contacts",
            [(2, 0), (1, 3)],
            [0.5, 0.8],
            axes2,
            dtype="float32",
            symmetry="unordered",
            original_name="c.arrow",
        ).finalize()
        assert s_unord.artifact_id == s_unord_equiv.artifact_id

        # Duplicate under unordered symmetry rejected
        with pytest.raises(ValueError, match="Duplicate sparse index"):
            ArrayArtifact.draft_sparse(
                "contacts",
                [(1, 3), (3, 1)],
                [0.5, 0.5],
                axes2,
                dtype="float32",
                symmetry="unordered",
                original_name="c.arrow",
            )

        # 3-body reversal invariant (A, B, A)
        axes3 = [_axis("res", 4), _axis("ligand", 5), _axis("res", 4)]
        s_rev = ArrayArtifact.draft_sparse(
            "triples",
            [(3, 4, 1)],
            [7.0],
            axes3,
            dtype="float64",
            symmetry="reversal_invariant",
            original_name="t.arrow",
        ).finalize()
        r_idx, _ = s_rev.to_coo()
        assert r_idx.tolist() == [[1, 4, 3]]

        with pytest.raises(ValueError, match="Duplicate sparse index"):
            ArrayArtifact.draft_sparse(
                "triples",
                [(3, 4, 1), (1, 4, 3)],
                [7.0, 7.0],
                axes3,
                dtype="float64",
                symmetry="reversal_invariant",
                original_name="t.arrow",
            )

    def test_dense_symmetry_validation(self) -> None:
        axes2 = [_axis("res", 3), _axis("res", 3)]
        mat = [
            [0.0, float("nan"), -0.0],
            [float("nan"), 1.0, 2.0],
            [0.0, 2.0, 3.0],
        ]
        sym = ArrayArtifact.draft_dense(
            "pae",
            mat,
            axes2,
            dtype="float32",
            symmetry="unordered",
            original_name="pae.arrow",
        ).finalize()
        assert sym.is_finalized

        asym = [
            [0.0, 1.0, 2.0],
            [9.0, 0.0, 3.0],
            [2.0, 3.0, 0.0],
        ]
        with pytest.raises(ValueError, match="violates symmetry"):
            ArrayArtifact.draft_dense(
                "pae",
                asym,
                axes2,
                dtype="float32",
                symmetry="unordered",
                original_name="pae.arrow",
            )

        # Null vs NaN asymmetry rejected
        null_vs_nan = [
            [0.0, None],
            [float("nan"), 0.0],
        ]
        with pytest.raises(ValueError, match="violates symmetry"):
            ArrayArtifact.draft_dense(
                "pae",
                null_vs_nan,
                [_axis("res", 2), _axis("res", 2)],
                dtype="float32",
                symmetry="unordered",
                original_name="pae.arrow",
            )

    def test_validation_error_cases(self) -> None:
        # Incompatible symmetry axes
        with pytest.raises(ValueError, match="share"):
            ArrayArtifact.draft_dense(
                "bad",
                [[1.0, 1.0], [1.0, 1.0]],
                [_axis("res", 2), _axis("atom", 2)],
                dtype="float32",
                symmetry="unordered",
                original_name="bad.arrow",
            )
        with pytest.raises(ValueError, match="n_body >= 2"):
            ArrayArtifact.draft_dense(
                "bad",
                [1.0, 2.0],
                [_axis("res", 2)],
                dtype="float32",
                symmetry="unordered",
                original_name="bad.arrow",
            )

        # Out-of-bounds sparse index
        with pytest.raises(ValueError, match="out of bounds"):
            ArrayArtifact.draft_sparse(
                "bad",
                [(0, 5)],
                [1.0],
                [_axis("r", 3), _axis("r", 3)],
                dtype="float32",
                original_name="bad.arrow",
            )

        # Category restrictions
        with pytest.raises(ValueError, match="value_shape == \\(\\)"):
            ArrayArtifact.draft_dense(
                "bad",
                [["a", "b"]],
                [_axis("r", 1)],
                dtype="category",
                value_shape=(2,),
                categories=["a", "b"],
                original_name="bad.arrow",
            )
        with pytest.raises(ValueError, match="outside declared categories"):
            ArrayArtifact.draft_dense(
                "bad",
                ["a", "unknown"],
                [_axis("r", 2)],
                dtype="category",
                categories=["a", "b"],
                original_name="bad.arrow",
            )
        with pytest.raises(ValueError, match="categories must be None"):
            ArrayArtifact.draft_dense(
                "bad",
                [1.0, 2.0],
                [_axis("r", 2)],
                dtype="float32",
                categories=["a"],
                original_name="bad.arrow",
            )

        # Duplicate non-None axis names
        with pytest.raises(ValueError, match="distinct"):
            ArrayArtifact.draft_dense(
                "bad",
                [[1.0, 2.0], [3.0, 4.0]],
                [_axis("res", 2, name="chain"), _axis("res", 2, name="chain")],
                dtype="float32",
                original_name="bad.arrow",
            )

        # Fill value constraints
        with pytest.raises(ValueError, match="fill_value=None"):
            ArrayArtifact(
                array_name="bad",
                n_body=1,
                layout="dense",
                dtype="float32",
                axis_types=("r",),
                shape=(2,),
                value_shape=(),
                symmetry="ordered",
                missing_semantics="none",
                fill_value=0.0,
                axes=(_axis("r", 2),),
                payload=b"x",
            ).finalize()
        with pytest.raises(ValueError, match="finite"):
            ArrayArtifact.draft_sparse(
                "bad",
                [(0,)],
                [1.0],
                [_axis("r", 2)],
                dtype="float32",
                fill_value=float("nan"),
                original_name="bad.arrow",
            )
        with pytest.raises(ValueError, match="not in declared categories"):
            ArrayArtifact.draft_sparse(
                "bad",
                [(0,)],
                ["a"],
                [_axis("r", 2)],
                dtype="category",
                categories=["a", "b"],
                fill_value="z",
                original_name="bad.arrow",
            )

        # Axis coord validation
        with pytest.raises(ValidationError, match="does not match axis length"):
            ArrayAxis(entity_type="res", length=3, coords={"chain": ["A", "B"]})
        with pytest.raises(ValidationError, match="finite JSON"):
            ArrayAxis(entity_type="res", length=2, coords={"x": [1.0, float("nan")]})
        with pytest.raises(ValidationError, match="non-empty"):
            ArrayAxis(entity_type="res", length=1, coords={"": [1]})

        # Shape and type mismatch
        with pytest.raises(ValueError, match="shape"):
            ArrayArtifact.draft_dense(
                "bad",
                np.zeros(4, dtype=np.float32),
                [_axis("r", 2), _axis("r", 2)],
                dtype="float32",
                original_name="bad.arrow",
            )
        with pytest.raises(ValueError, match="integers"):
            ArrayArtifact.draft_dense(
                "bad",
                [1.5, 2.0],
                [_axis("r", 2)],
                dtype="int32",
                original_name="bad.arrow",
            )


class TestIdentityStabilityAndImmutability:
    def test_canonical_id_ignores_encoding_differences(self) -> None:
        ax = [_axis("res", 4)]
        nan_a = struct.unpack("<f", struct.pack("<I", 0x7FC00001))[0]
        nan_b = struct.unpack("<f", struct.pack("<I", 0xFFC01234))[0]

        base = ArrayArtifact.draft_dense(
            "scores",
            [-0.0, None, nan_a, 1.5],
            ax,
            dtype="float32",
            original_name="scores.arrow",
        ).finalize()

        other_bits = ArrayArtifact.draft_dense(
            "scores",
            [0.0, None, nan_b, 1.5],
            ax,
            dtype="float32",
            original_name="scores.arrow",
        ).finalize()
        assert base.artifact_id == other_bits.artifact_id

        # Re-encode with Zstd compression, 2 record batches, and dirty null-slot bytes
        raw_vals = np.array([0.0, 999.0, nan_b, 1.5], dtype=np.float32)
        dirty_buf = pa.py_buffer(raw_vals.tobytes())
        # Dirty trailing high bits in validity byte (only 4 bits valid: 0b1101 = 0x0d, set high bits 0xf0)
        dirty_valid = pa.py_buffer(bytes([0xFD]))
        dirty_arr = pa.Array.from_buffers(
            pa.float32(), 4, [dirty_valid, dirty_buf], null_count=1
        )
        t1 = pa.table({"values": dirty_arr.slice(0, 2)})
        t2 = pa.table({"values": dirty_arr.slice(2, 2)})
        sink = pa.BufferOutputStream()
        opts = ipc.IpcWriteOptions(compression="zstd")
        with ipc.new_stream(sink, t1.schema, options=opts) as writer:
            writer.write_table(t1)
            writer.write_table(t2)
        reencoded = base.model_copy(
            update={"artifact_id": None, "payload": sink.getvalue().to_pybytes()}
        ).finalize()
        assert reencoded.artifact_id == base.artifact_id

        # Float64 NaN bit patterns & -0.0
        f64_nan1 = struct.unpack("<d", struct.pack("<Q", 0x7FF8000000000001))[0]
        f64_nan2 = struct.unpack("<d", struct.pack("<Q", 0xFFF8123456789ABC))[0]
        a64 = ArrayArtifact.draft_dense(
            "d64",
            [-0.0, f64_nan1],
            [_axis("r", 2)],
            dtype="float64",
            original_name="d64",
        ).finalize()
        b64 = ArrayArtifact.draft_dense(
            "d64",
            [0.0, f64_nan2],
            [_axis("r", 2)],
            dtype="float64",
            original_name="d64",
        ).finalize()
        assert a64.artifact_id == b64.artifact_id

        # Sliced Arrow array (offset > 0) produces identical canonical ID
        sliced = pa.array(
            [99.0, -0.0, None, nan_b, 1.5, 88.0], type=pa.float32()
        ).slice(1, 4)
        from_slice = ArrayArtifact.draft_dense(
            "scores", sliced, ax, dtype="float32", original_name="scores.arrow"
        ).finalize()
        assert from_slice.artifact_id == base.artifact_id

        # Signed zero fill_value normalizes identically
        neg_zero_fill = ArrayArtifact.draft_sparse(
            "sf",
            [(0,)],
            [1.0],
            [_axis("r", 2)],
            dtype="float32",
            fill_value=-0.0,
            original_name="sf.arrow",
        ).finalize()
        pos_zero_fill = ArrayArtifact.draft_sparse(
            "sf",
            [(0,)],
            [1.0],
            [_axis("r", 2)],
            dtype="float32",
            fill_value=0.0,
            original_name="sf.arrow",
        ).finalize()
        assert neg_zero_fill.fill_value == 0.0
        assert neg_zero_fill.artifact_id == pos_zero_fill.artifact_id

    def test_post_finalization_nested_coords_mutation_detected(self) -> None:
        ax = _axis("residue", 2, coords={"chain": ["A", "A"]})
        art = ArrayArtifact.draft_dense(
            "scores",
            [1.0, 2.0],
            [ax],
            dtype="float32",
            original_name="scores.arrow",
        ).finalize()

        with pytest.raises(TypeError, match="Cannot modify finalized"):
            art.array_name = "changed"

        # Mutate nested list inside frozen ArrayAxis.coords
        art.axes[0].coords["chain"].append("B")
        with pytest.raises(ArtifactIntegrityError, match="was mutated"):
            art.to_row()
        with pytest.raises(ArtifactIntegrityError, match="was mutated"):
            art.to_arrow()
        with pytest.raises(ArtifactIntegrityError, match="was mutated"):
            art.finalize()


class TestMaterializationAndSubclassability:
    def test_materialize_writes_self_describing_arrow_file(
        self, tmp_path: Path
    ) -> None:
        art = ArrayArtifact.draft_dense(
            "dssp",
            ["helix", None, "loop"],
            [_axis("residue", 3, coords={"res_id": [1, 2, 3]})],
            dtype="category",
            categories=["helix", "sheet", "loop"],
            units="state",
            original_name="dssp.arrow",
            metadata={"source": "unit"},
        ).finalize()
        path = art.materialize_to(str(tmp_path))
        assert path == os.path.join(str(tmp_path), f"{art.artifact_id}.arrow")
        assert art.materialized_path == path

        with ipc.open_file(path) as reader:
            table = reader.read_all()
        meta = json.loads(table.schema.metadata[b"artisan.array"].decode("utf-8"))
        assert meta["artifact_id"] == art.artifact_id
        assert meta["artifact_type"] == "array"
        assert meta["array_name"] == "dssp"
        assert meta["categories"] == ["helix", "sheet", "loop"]
        assert meta["units"] == "state"
        assert meta["axes"][0]["coords"] == {"res_id": [1, 2, 3]}
        assert pl.read_ipc(path).height == 3

        with pytest.raises(ValueError, match="format conversion"):
            art.materialize_to(str(tmp_path), format="npz")

        # 0-row categorical preserves dictionary in materialized .arrow file
        empty_dir = tmp_path / "empty_cat"
        empty_dir.mkdir()
        empty_cat = ArrayArtifact.draft_sparse(
            "empty_dssp",
            [],
            [],
            [_axis("residue", 3)],
            dtype="category",
            categories=["helix", "sheet", "loop"],
            original_name="empty_dssp.arrow",
        ).finalize()
        empty_path = empty_cat.materialize_to(str(empty_dir))
        with ipc.open_file(empty_path) as reader:
            empty_table = reader.read_all()
        assert empty_table.num_rows == 0
        assert empty_table.schema.field("values").type == pa.dictionary(
            pa.int32(), pa.string()
        )
        assert pl.read_ipc(empty_path).height == 0

    def test_subclassability_and_distinct_id(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            ArtifactTypeDef, "_registry", dict(ArtifactTypeDef._registry)
        )
        monkeypatch.setattr(ArtifactTypes, "_registry", dict(ArtifactTypes._registry))
        original_names = set(vars(ArtifactTypes))
        try:

            class SubArrayArtifact(ArrayArtifact):
                artifact_type: str = Field(default="sub_array", frozen=True)

            class SubArrayTypeDef(ArtifactTypeDef):
                key = "sub_array"
                table_path = "artifacts/sub_arrays"
                model = SubArrayArtifact
                required_references = staticmethod(resolve_array_references)

            subj = _subject()
            axes = [_axis("residue", 2, subject_id=subj.artifact_id)]
            base = ArrayArtifact.draft_dense(
                "x", [1.0, 2.0], axes, dtype="float32", original_name="x.arrow"
            ).finalize()
            sub = SubArrayArtifact.draft_dense(
                "x", [1.0, 2.0], axes, dtype="float32", original_name="x.arrow"
            ).finalize()
            assert isinstance(sub, SubArrayArtifact)
            assert sub.artifact_type == "sub_array"
            assert sub.artifact_id != base.artifact_id

            sub_sparse = SubArrayArtifact.draft_sparse(
                "xs", [(0,)], [3.0], axes, dtype="float32", original_name="xs.arrow"
            ).finalize()
            assert isinstance(sub_sparse, SubArrayArtifact)
            assert sub_sparse.artifact_type == "sub_array"

            addr = OccurrenceAddress(invocation_id="in", role="subj", index=0)
            refs = resolve_array_references(sub, ReferenceContext({addr: subj}))
            assert refs == (
                RequiredReference(
                    address=addr,
                    artifact_id=subj.artifact_id,
                    artifact_type=subj.artifact_type,
                ),
            )
        finally:
            for attr in set(vars(ArtifactTypes)) - original_names:
                with contextlib.suppress(AttributeError):
                    delattr(ArtifactTypes, attr)


class TestReferencesAndLocalContext:
    def test_resolve_array_references_variants(self) -> None:
        s1 = _subject("s1")
        s2 = _subject("s2")
        a1 = OccurrenceAddress(invocation_id="in", role="s1", index=0)
        a2 = OccurrenceAddress(invocation_id="in", role="s2", index=0)

        unbound = ArrayArtifact.draft_dense(
            "u", [1.0, 2.0], [_axis("r", 2)], dtype="float32", original_name="u.arrow"
        ).finalize()
        assert resolve_array_references(unbound, ReferenceContext({})) == ()

        self_pair = ArrayArtifact.draft_dense(
            "sp",
            [[1.0, 2.0], [2.0, 1.0]],
            [_axis("r", 2, subject_id=s1.artifact_id)] * 2,
            dtype="float32",
            symmetry="unordered",
            original_name="sp.arrow",
        ).finalize()
        assert resolve_array_references(self_pair, ReferenceContext({a1: s1})) == (
            RequiredReference(
                address=a1, artifact_id=s1.artifact_id, artifact_type="metric"
            ),
        )

        multi = ArrayArtifact.draft_dense(
            "mp",
            [[1.0, 2.0], [3.0, 4.0]],
            [
                _axis("r", 2, name="binder", subject_id=s1.artifact_id),
                _axis("r", 2, name="target", subject_id=s2.artifact_id),
            ],
            dtype="float32",
            original_name="mp.arrow",
        ).finalize()
        assert resolve_array_references(multi, ReferenceContext({a1: s1, a2: s2})) == (
            RequiredReference(
                address=a1, artifact_id=s1.artifact_id, artifact_type="metric"
            ),
            RequiredReference(
                address=a2, artifact_id=s2.artifact_id, artifact_type="metric"
            ),
        )

        # Missing referent fails
        with pytest.raises(ValueError, match="missing or ambiguous"):
            resolve_array_references(multi, ReferenceContext({a1: s1}))

        # Duplicate equal-content candidates fail unless disambiguated by direct_parents
        a1_dup = OccurrenceAddress(invocation_id="in", role="s1_dup", index=0)
        with pytest.raises(ValueError, match="missing or ambiguous"):
            resolve_array_references(self_pair, ReferenceContext({a1: s1, a1_dup: s1}))
        disambiguated = resolve_array_references(
            self_pair,
            ReferenceContext({a1: s1, a1_dup: s1}, direct_parents=(a1_dup,)),
        )
        assert disambiguated[0].address == a1_dup

    def test_standalone_frozen_context_and_run_operation_bound_arrays(self) -> None:
        class ReadBoundArray(OperationDefinition):
            class InputRole(StrEnum):
                arr = "arr"
                subject = "subject"

            class OutputRole(StrEnum):
                out = "out"

            name = "test_read_bound_array"
            inputs: ClassVar[dict[str, InputSpec]] = {
                InputRole.arr: InputSpec(artifact_type="array", materialize=False),
                InputRole.subject: InputSpec(
                    artifact_type="metric", required=False, materialize=False
                ),
            }
            outputs: ClassVar[dict[str, OutputSpec]] = {
                OutputRole.out: OutputSpec(
                    artifact_type="metric",
                    derives_from={"inputs": [InputRole.arr]},
                )
            }

            def preprocess(self, inputs: PreprocessInput) -> dict[str, object]:
                from artisan.operations.base import PerArtifact

                arr = inputs.input_artifacts["arr"][0]
                assert isinstance(arr, ArrayArtifact)
                return {"mean": PerArtifact([float(arr.to_numpy().mean())])}

            def execute_function(self, inputs):  # type: ignore[no-untyped-def]
                return {"mean": inputs.inputs["mean"]}

            def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
                res = ArtifactResult()
                res.add_artifact(
                    "out",
                    MetricArtifact.draft(
                        {"mean": inputs.memory_outputs["mean"][0]}, "mean.json"
                    ),
                    sources={"arr": [inputs.ref("arr", index=0)]},
                )
                return res

        metric_subj = _subject("s1")
        bound = ArrayArtifact.draft_dense(
            "scores",
            [2.0, 4.0],
            [_axis("r", 2, subject_id=metric_subj.artifact_id)],
            dtype="float32",
            original_name="scores.arrow",
        ).finalize()
        unbound = ArrayArtifact.draft_dense(
            "scores",
            [2.0, 4.0],
            [_axis("r", 2)],
            dtype="float32",
            original_name="scores.arrow",
        ).finalize()

        # capture_local_context resolves bound array against {**inventory, **captured}
        plan = compile_definition(ReadBoundArray)
        frozen_ctx, captured = capture_local_context(
            plan,
            FrozenInputContext(
                "local",
                {"arr": [bound], "subject": [metric_subj]},
            ),
        )
        assert not captured
        assert len(frozen_ctx.references) == 1
        assert frozen_ctx.references[0].members == (
            OccurrenceAddress(invocation_id="local", role="subject", index=0),
        )

        # Unbound succeeds without subject
        res_unbound = run_operation(ReadBoundArray, inputs={"arr": [unbound]})
        assert res_unbound.artifacts["out"][0].values == {"mean": 3.0}

        # Bound succeeds with subject
        res_bound = run_operation(
            ReadBoundArray,
            inputs={"arr": [bound], "subject": [metric_subj]},
        )
        assert res_bound.artifacts["out"][0].values == {"mean": 3.0}

        # Bound fails cleanly if subject is omitted
        with pytest.raises(ValueError, match="missing or ambiguous"):
            run_operation(ReadBoundArray, inputs={"arr": [bound]})


def test_numpy_not_imported_on_module_load_or_draft(tmp_path: Path) -> None:
    import ast
    from pathlib import Path as _Path

    import artisan.schemas.artifact.array as array_mod

    tree = ast.parse(_Path(array_mod.__file__).read_text())
    for node in tree.body:
        if isinstance(node, ast.Import):
            assert all(not alias.name.startswith("numpy") for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            assert not node.module.startswith("numpy")

    program = "\n".join(
        [
            "import sys",
            "from importlib.abc import MetaPathFinder",
            "class _BlockNp(MetaPathFinder):",
            "    def find_spec(self, fullname, path, target=None):",
            "        if fullname == 'numpy' or fullname.startswith('numpy.'):",
            "            raise ModuleNotFoundError('No module named numpy')",
            "        return None",
            "sys.meta_path.insert(0, _BlockNp())",
            "from artisan.schemas.artifact.array import ArrayArtifact, ArrayAxis",
            "assert 'numpy' not in sys.modules",
            "ax = [ArrayAxis(entity_type='r', length=2)]",
            "d = ArrayArtifact.draft_dense('x', [1.0, 2.0], ax, dtype='float32', original_name='x.arrow').finalize()",
            "s = ArrayArtifact.draft_sparse('xs', [(0,)], [3.0], ax, dtype='float32', original_name='xs.arrow').finalize()",
            "_ = ArrayArtifact.from_row(d.to_row()).to_polars()",
            f"d.materialize_to({str(tmp_path)!r})",
            "assert 'numpy' not in sys.modules",
        ]
    )
    subprocess.run([sys.executable, "-I", "-c", program], check=True, timeout=20)
