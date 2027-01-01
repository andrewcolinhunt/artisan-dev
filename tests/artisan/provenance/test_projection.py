"""Unit tests for declarative, cardinality-checked lineage projection."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import polars as pl
import pytest
from fixtures.retained_inspection import commit_inspection_attempt, inspection_store
from pydantic import ValidationError

from artisan.errors import ErrorCode, LineageAmbiguityError
from artisan.provenance import (
    AncestorSpec,
    AnchorSpec,
    DescendantSpec,
    project_lineage,
)
from artisan.schemas import CSVArtifact, MetricArtifact
from artisan.storage import ArtifactStore, export_publication


def _csv(
    value: str, name: str, step: int, *, metadata: dict | None = None
) -> CSVArtifact:
    return CSVArtifact.draft(
        f"v\n{value}\n".encode(), name, step, metadata=metadata
    ).finalize()


def _metric(
    values: dict | bytes, name: str, step: int, *, metadata: dict | None = None
) -> MetricArtifact:
    if isinstance(values, bytes):
        return MetricArtifact(
            content=values,
            original_name=name,
            extension=".json",
            origin_step_number=step,
            metadata=metadata or {},
        ).finalize()
    return MetricArtifact.draft(values, name, step, metadata=metadata).finalize()


@pytest.fixture
def refold_fixture(tmp_path: Path) -> tuple[ArtifactStore, dict[str, str]]:
    """Create a realistic design -> config -> 2 refolds -> metrics + AlignmentRMSD store."""
    delta_root = tmp_path / "store"
    committer = inspection_store(delta_root)
    root = str(delta_root)

    design_1 = _csv("d1", "design_1.csv", 0, metadata={"family": "enzyme"})
    design_2 = _csv("d2", "design_2.csv", 0, metadata={"family": "orphan"})
    design_m1 = _metric({"design_loss": 0.25}, "design_m1.json", 1)
    cfg_1 = _csv("cfg1", "cfg_1.csv", 2, metadata={"context": "target", "panel": 1})
    refold_s1 = _csv(
        "r1",
        "refold_s1.csv",
        3,
        metadata={"config_id": cfg_1.artifact_id, "seed": 401},
    )
    refold_s2 = _csv(
        "r2",
        "refold_s2.csv",
        3,
        metadata={"config_id": cfg_1.artifact_id, "seed": 402},
    )
    pred_m1 = _metric(
        {
            "nested": {"confidence": 0.912345678901234},
            "exact_int": 9007199254740993,
            "ok": True,
            "label": "good",
            "per_chain": [0.9, 0.92],
        },
        "pred_m1.json",
        4,
    )
    pred_m2 = _metric(
        b'{"nested":{"confidence":0.854321098765432},"exact_int":42,"ok":false,"label":"ok","bad_float":NaN,"per_chain":[0.8,0.85]}',
        "pred_m2.json",
        5,
    )
    rmsd_1 = _metric({"backbone_rmsd": 0.412345678901234}, "rmsd_1.json", 6)
    rmsd_2 = _metric({"backbone_rmsd": 1.234567890123456}, "rmsd_2.json", 7)

    commit_inspection_attempt(
        root,
        committer=committer,
        run_id="run-1",
        number=0,
        name="design",
        outputs={"structure": [design_1, design_2]},
    )
    commit_inspection_attempt(
        root,
        committer=committer,
        run_id="run-1",
        number=1,
        name="design_score",
        inputs={"structure": [design_1]},
        outputs={"metrics": [design_m1]},
    )
    commit_inspection_attempt(
        root,
        committer=committer,
        run_id="run-1",
        number=2,
        name="make_config",
        inputs={"structure": [design_1]},
        outputs={"config": [cfg_1]},
    )
    commit_inspection_attempt(
        root,
        committer=committer,
        run_id="run-1",
        number=3,
        name="refold",
        inputs={"config": [cfg_1]},
        outputs={"structure": [refold_s1, refold_s2]},
    )
    commit_inspection_attempt(
        root,
        committer=committer,
        run_id="run-1",
        number=4,
        name="refold_score",
        inputs={"structure": [refold_s1]},
        outputs={"metrics": [pred_m1]},
    )
    commit_inspection_attempt(
        root,
        committer=committer,
        run_id="run-1",
        number=5,
        name="refold_score",
        inputs={"structure": [refold_s2]},
        outputs={"metrics": [pred_m2]},
    )
    commit_inspection_attempt(
        root,
        committer=committer,
        run_id="run-1",
        number=6,
        name="alignment_rmsd",
        inputs={"reference": [design_1], "mobile": [refold_s1]},
        outputs={"metrics": [rmsd_1]},
    )
    commit_inspection_attempt(
        root,
        committer=committer,
        run_id="run-1",
        number=7,
        name="alignment_rmsd",
        inputs={"reference": [design_1], "mobile": [refold_s2]},
        outputs={"metrics": [rmsd_2]},
    )

    store = ArtifactStore(root, files_root=committer.files_root)
    ids = {
        "design_1": design_1.artifact_id or "",
        "design_2": design_2.artifact_id or "",
        "design_m1": design_m1.artifact_id or "",
        "cfg_1": cfg_1.artifact_id or "",
        "refold_s1": refold_s1.artifact_id or "",
        "refold_s2": refold_s2.artifact_id or "",
        "pred_m1": pred_m1.artifact_id or "",
        "pred_m2": pred_m2.artifact_id or "",
        "rmsd_1": rmsd_1.artifact_id or "",
        "rmsd_2": rmsd_2.artifact_id or "",
    }
    return store, ids


def test_project_lineage_refold_diamond_edge_role_disambiguation_and_publication_parity(
    refold_fixture: tuple[ArtifactStore, dict[str, str]],
    tmp_path: Path,
) -> None:
    store, ids = refold_fixture

    # Anchor on refold predictions, join back to config + design, forward to refold_score,
    # alignment_rmsd (disambiguated by edge_source_role="mobile"), and upstream design_score
    # via from_ancestor="design".
    anchor = AnchorSpec(
        pipeline_run_id="run-1",
        step_name="refold",
        metadata_keys=["config_id", "seed"],
        include_name=True,
    )
    ancestors = {
        "config": AncestorSpec(
            step_name="make_config",
            include_name=True,
            include_step=True,
            metadata_keys=["context", "panel"],
        ),
        "design": AncestorSpec(
            step_name="design",
            include_name=True,
            metadata_keys=["family"],
        ),
    }
    descendants = {
        "pred": DescendantSpec(
            step_name="refold_score",
            artifact_type="metric",
            stop_at_types=("csv",),
        ),
        "rmsd": DescendantSpec(
            step_name="alignment_rmsd",
            artifact_type="metric",
            edge_source_role="mobile",
        ),
        "design_score": DescendantSpec(
            from_ancestor="design",
            step_name="design_score",
            artifact_type="metric",
        ),
    }

    df = project_lineage(
        store, anchor=anchor, ancestors=ancestors, descendants=descendants
    )
    assert df.height == 2
    assert df.schema["meta::seed"] == pl.Int64
    assert df.schema["config::meta::panel"] == pl.Int64
    assert df.schema["pred::nested.confidence"] == pl.Float64
    assert df.schema["pred::exact_int"] == pl.Int64
    assert df.schema["pred::ok"] == pl.Boolean
    assert df.schema["pred::label"] == pl.String
    assert df.schema["pred::per_chain__json"] == pl.String
    assert df.schema["rmsd::backbone_rmsd"] == pl.Float64

    by_seed = {row["meta::seed"]: row for row in df.iter_rows(named=True)}
    s1 = by_seed[401]
    assert s1["artifact_id"] == ids["refold_s1"]
    assert s1["original_name"] == "refold_s1"
    assert s1["config::artifact_id"] == ids["cfg_1"]
    assert s1["config::original_name"] == "cfg_1"
    assert s1["config::step_number"] == 2
    assert s1["config::step_name"] == "make_config"
    assert s1["config::meta::context"] == "target"
    assert s1["design::artifact_id"] == ids["design_1"]
    assert s1["design::meta::family"] == "enzyme"
    assert abs(s1["pred::nested.confidence"] - 0.912345678901234) < 1e-15
    assert s1["pred::exact_int"] == 9007199254740993
    assert s1["pred::ok"] is True
    assert s1["pred::label"] == "good"
    assert json.loads(s1["pred::per_chain__json"]) == [0.9, 0.92]
    assert abs(s1["rmsd::backbone_rmsd"] - 0.412345678901234) < 1e-15
    assert s1["design_score::design_loss"] == 0.25

    s2 = by_seed[402]
    assert s2["pred::bad_float"] is None
    assert abs(s2["pred::nested.confidence"] - 0.854321098765432) < 1e-15
    assert abs(s2["rmsd::backbone_rmsd"] - 1.234567890123456) < 1e-15
    assert s2["design_score::design_loss"] == 0.25

    # Exact parity on PublicationExport.open_store()
    publication = export_publication(store, tmp_path / "bundle", redact=())
    pub_df = project_lineage(
        publication.open_store(),
        anchor=anchor,
        ancestors=ancestors,
        descendants=descendants,
    )
    assert pub_df.equals(df)


def test_project_lineage_disambiguates_alignment_rmsd_ancestors_by_edge_source_role(
    refold_fixture: tuple[ArtifactStore, dict[str, str]],
) -> None:
    store, ids = refold_fixture

    # Without edge_source_role, alignment_rmsd has multiple csv ancestors (design_1, cfg_1, refold_s1)
    with pytest.raises(LineageAmbiguityError) as exc_info:
        project_lineage(
            store,
            anchor=AnchorSpec(pipeline_run_id="run-1", step_name="alignment_rmsd"),
            ancestors={"parent": AncestorSpec(artifact_type="csv")},
        )
    err = exc_info.value
    assert err.code == ErrorCode.LINEAGE_AMBIGUOUS
    assert err.error_type == "validation"
    assert err.envelope.field == "parent"
    assert "parent" in str(err)
    assert ids["design_1"] in str(err)
    assert "step_name=" in str(err)
    assert "edge_source_role" in (err.envelope.hint or "")

    # Disambiguate reference vs mobile via edge_source_role + max_depth=1
    df = project_lineage(
        store,
        anchor=AnchorSpec(pipeline_run_id="run-1", step_name="alignment_rmsd"),
        ancestors={
            "reference": AncestorSpec(
                artifact_type="csv", edge_source_role="reference", max_depth=1
            ),
            "mobile": AncestorSpec(
                artifact_type="csv", edge_source_role="mobile", max_depth=1
            ),
        },
    )
    assert df.height == 2
    by_rmsd = {row["artifact_id"]: row for row in df.iter_rows(named=True)}
    assert by_rmsd[ids["rmsd_1"]]["reference::artifact_id"] == ids["design_1"]
    assert by_rmsd[ids["rmsd_1"]]["mobile::artifact_id"] == ids["refold_s1"]
    assert by_rmsd[ids["rmsd_2"]]["reference::artifact_id"] == ids["design_1"]
    assert by_rmsd[ids["rmsd_2"]]["mobile::artifact_id"] == ids["refold_s2"]


def test_project_lineage_multi_modes_and_left_join_preservation(
    refold_fixture: tuple[ArtifactStore, dict[str, str]],
) -> None:
    store, ids = refold_fixture

    # Anchor on design step (design_1 has 2 refolds; design_2 has 0 refolds)
    # Default multi="error" fails fast on design_1
    with pytest.raises(LineageAmbiguityError) as exc_info:
        project_lineage(
            store,
            anchor=AnchorSpec(pipeline_run_id="run-1", step_name="design"),
            descendants={"refold": DescendantSpec(step_name="refold")},
        )
    assert exc_info.value.envelope.field == "refold"
    assert ids["design_1"] in str(exc_info.value)

    # multi="rows" expands design_1 to 2 rows and preserves design_2 with nulls
    rows_df = project_lineage(
        store,
        anchor=AnchorSpec(pipeline_run_id="run-1", step_name="design"),
        descendants={
            "refold": DescendantSpec(
                step_name="refold",
                multi="rows",
                include_name=True,
                metadata_keys=["seed"],
            ),
            "design_score": DescendantSpec(
                step_name="design_score",
                artifact_type="metric",
                stop_at_types=("csv",),
            ),
        },
    )
    assert rows_df.height == 3
    d1_rows = rows_df.filter(pl.col("artifact_id") == ids["design_1"])
    assert d1_rows.height == 2
    assert set(d1_rows["refold::artifact_id"].to_list()) == {
        ids["refold_s1"],
        ids["refold_s2"],
    }
    assert d1_rows["design_score::design_loss"].to_list() == [0.25, 0.25]

    d2_rows = rows_df.filter(pl.col("artifact_id") == ids["design_2"])
    assert d2_rows.height == 1
    assert d2_rows["refold::artifact_id"][0] is None
    assert d2_rows["refold::original_name"][0] is None
    assert d2_rows["design_score::design_loss"][0] is None

    # multi="list" preserves 1 row per anchor, empty list [] for unmatched design_2
    list_df = project_lineage(
        store,
        anchor=AnchorSpec(pipeline_run_id="run-1", step_name="design"),
        descendants={
            "refold": DescendantSpec(
                step_name="refold",
                multi="list",
                include_name=True,
                include_step=True,
                metadata_keys=["seed"],
            ),
            "rmsd_ids": DescendantSpec(
                step_name="alignment_rmsd",
                artifact_type="metric",
                edge_source_role="reference",
                multi="list",
                flatten_metrics=False,
            ),
        },
    )
    assert list_df.height == 2
    assert list_df.schema["refold::artifact_id"] == pl.List(pl.String)
    assert list_df.schema["refold::original_name"] == pl.List(pl.String)
    assert list_df.schema["refold::step_number"] == pl.List(pl.Int32)
    by_id = {row["artifact_id"]: row for row in list_df.iter_rows(named=True)}
    assert set(by_id[ids["design_1"]]["refold::artifact_id"]) == {
        ids["refold_s1"],
        ids["refold_s2"],
    }
    assert len(by_id[ids["design_1"]]["refold::original_name"]) == 2
    assert set(by_id[ids["design_1"]]["rmsd_ids::artifact_id"]) == {
        ids["rmsd_1"],
        ids["rmsd_2"],
    }
    assert by_id[ids["design_2"]]["refold::artifact_id"] == []
    assert by_id[ids["design_2"]]["refold::original_name"] == []
    assert by_id[ids["design_2"]]["rmsd_ids::artifact_id"] == []


def test_project_lineage_through_ancestors_unscoped_and_empty_anchors(
    refold_fixture: tuple[ArtifactStore, dict[str, str]],
) -> None:
    store, ids = refold_fixture

    # through_ancestors=True from refold_s1 collects design_score (attached to ancestor design_1)
    df = project_lineage(
        store,
        anchor=AnchorSpec(artifact_ids=[ids["refold_s1"], ids["design_2"]]),
        descendants={
            "upstream_score": DescendantSpec(
                step_name="design_score",
                artifact_type="metric",
                through_ancestors=True,
                metric_names=["design_loss", "absent_key"],
            ),
        },
        separator=".",
    )
    assert df.height == 2
    assert df["role"].to_list() == [None, None]
    by_id = {row["artifact_id"]: row for row in df.iter_rows(named=True)}
    assert by_id[ids["refold_s1"]]["upstream_score.design_loss"] == 0.25
    assert by_id[ids["refold_s1"]]["upstream_score.absent_key"] is None
    assert by_id[ids["design_2"]]["upstream_score.artifact_id"] is None
    assert by_id[ids["design_2"]]["upstream_score.design_loss"] is None

    # Empty anchor returns 0-row schema-valid DataFrame
    empty = project_lineage(
        store,
        anchor=AnchorSpec(
            pipeline_run_id="run-1",
            step_name="nonexistent",
            metadata_keys=["seed"],
        ),
        ancestors={"cfg": AncestorSpec(include_name=True, include_step=True)},
        descendants={
            "scores": DescendantSpec(artifact_type="metric", metric_names=["a", "b"]),
            "kids": DescendantSpec(multi="list"),
        },
    )
    assert empty.is_empty()
    assert empty.columns == [
        "artifact_id",
        "artifact_type",
        "role",
        "step_number",
        "step_name",
        "origin_step_number",
        "original_name",
        "meta::seed",
        "cfg::artifact_id",
        "cfg::original_name",
        "cfg::step_number",
        "cfg::step_name",
        "scores::artifact_id",
        "scores::a",
        "scores::b",
        "kids::artifact_id",
    ]
    assert empty.schema["scores::a"] == pl.Float64
    assert empty.schema["kids::artifact_id"] == pl.List(pl.String)


def test_project_lineage_single_read_scope_and_validation_errors(
    refold_fixture: tuple[ArtifactStore, dict[str, str]],
) -> None:
    store, _ = refold_fixture

    # Single outer read scope activation across all nested calls
    scope = store._read_scope
    assert scope is not None
    outer_entries = 0
    original_activate = scope.activate

    from contextlib import contextmanager

    @contextmanager
    def counting_activate():
        nonlocal outer_entries
        is_outer = scope.view is None
        if is_outer:
            outer_entries += 1
        with original_activate():
            yield

    with patch.object(scope, "activate", counting_activate):
        df = project_lineage(
            store,
            anchor=AnchorSpec(pipeline_run_id="run-1", step_name="refold"),
            ancestors={"config": AncestorSpec(step_name="make_config")},
            descendants={
                "pred": DescendantSpec(step_name="refold_score", artifact_type="metric")
            },
        )
    assert df.height == 2
    assert outer_entries == 1

    # Validation errors fail fast
    with pytest.raises(ValidationError):
        AnchorSpec(unknown_field="x")  # type: ignore[call-arg]
    with pytest.raises(ValidationError, match="flatten_metrics"):
        DescendantSpec(artifact_type="metric", multi="list")
    with pytest.raises(ValidationError, match="metric_names"):
        DescendantSpec(
            artifact_type="metric",
            multi="list",
            flatten_metrics=False,
            metric_names=["score"],
        )
    with pytest.raises(ValidationError, match="Cannot combine"):
        DescendantSpec(from_ancestor="cfg", through_ancestors=True)
    with pytest.raises(ValueError, match="unknown ancestor"):
        project_lineage(
            store,
            anchor=AnchorSpec(pipeline_run_id="run-1", step_name="refold"),
            descendants={"x": DescendantSpec(from_ancestor="missing")},
        )
    with pytest.raises(ValueError, match="Duplicate projection aliases"):
        project_lineage(
            store,
            anchor=AnchorSpec(pipeline_run_id="run-1", step_name="refold"),
            ancestors={"dup": AncestorSpec()},
            descendants={"dup": DescendantSpec()},
        )
    with pytest.raises(ValueError, match="separator"):
        project_lineage(
            store,
            anchor=AnchorSpec(pipeline_run_id="run-1", step_name="refold"),
            separator="",
        )


def test_project_lineage_multi_parent_from_ancestor_rows_and_list(
    tmp_path: Path,
) -> None:
    """Multi-parent config topology: multi='error' fails, rows/list + from_ancestor work."""
    delta_root = tmp_path / "store"
    committer = inspection_store(delta_root)
    root = str(delta_root)

    p1 = _csv("p1", "parent_1.csv", 0)
    p2 = _csv("p2", "parent_2.csv", 0)
    m1 = _metric({"p_score": 1.5}, "m1.json", 1)
    m2 = _metric({"p_score": 2.5}, "m2.json", 2)
    child = _csv("c", "child.csv", 3)

    commit_inspection_attempt(
        root,
        committer=committer,
        run_id="r",
        number=0,
        name="parents",
        outputs={"src": [p1, p2]},
    )
    commit_inspection_attempt(
        root,
        committer=committer,
        run_id="r",
        number=1,
        name="p_score",
        inputs={"src": [p1]},
        outputs={"metrics": [m1]},
    )
    commit_inspection_attempt(
        root,
        committer=committer,
        run_id="r",
        number=2,
        name="p_score",
        inputs={"src": [p2]},
        outputs={"metrics": [m2]},
    )
    commit_inspection_attempt(
        root,
        committer=committer,
        run_id="r",
        number=3,
        name="combine",
        inputs={"src": [p1, p2]},
        outputs={"out": [child]},
    )

    store = ArtifactStore(root, files_root=committer.files_root)

    with pytest.raises(LineageAmbiguityError):
        project_lineage(
            store,
            anchor=AnchorSpec(pipeline_run_id="r", step_name="combine"),
            ancestors={"parent": AncestorSpec(step_name="parents")},
        )

    # Expanding parent with multi="rows" allows scalar from_ancestor="parent" join
    rows_df = project_lineage(
        store,
        anchor=AnchorSpec(pipeline_run_id="r", step_name="combine"),
        ancestors={"parent": AncestorSpec(step_name="parents", multi="rows")},
        descendants={
            "parent_metric": DescendantSpec(
                from_ancestor="parent",
                step_name="p_score",
                artifact_type="metric",
            )
        },
    )
    assert rows_df.height == 2
    by_parent = {
        row["parent::artifact_id"]: row["parent_metric::p_score"]
        for row in rows_df.iter_rows(named=True)
    }
    assert by_parent == {p1.artifact_id: 1.5, p2.artifact_id: 2.5}

    # With multi="list" on parent, from_ancestor="parent" collects all descendant IDs under multi="list"
    list_df = project_lineage(
        store,
        anchor=AnchorSpec(pipeline_run_id="r", step_name="combine"),
        ancestors={"parent": AncestorSpec(step_name="parents", multi="list")},
        descendants={
            "parent_metrics": DescendantSpec(
                from_ancestor="parent",
                step_name="p_score",
                artifact_type="metric",
                multi="list",
                flatten_metrics=False,
            )
        },
    )
    assert list_df.height == 1
    assert set(list_df["parent_metrics::artifact_id"][0]) == {
        m1.artifact_id,
        m2.artifact_id,
    }


def test_project_lineage_auto_flattens_metric_hops_without_explicit_artifact_type(
    refold_fixture: tuple[ArtifactStore, dict[str, str]],
    tmp_path: Path,
) -> None:
    store, ids = refold_fixture

    # DescendantSpec omitting artifact_type still flattens metric columns by default.
    df = project_lineage(
        store,
        anchor=AnchorSpec(pipeline_run_id="run-1", step_name="refold"),
        descendants={
            "pred": DescendantSpec(step_name="refold_score", stop_at_types=("csv",)),
            "rmsd": DescendantSpec(
                step_name="alignment_rmsd",
                edge_source_role="mobile",
                metric_names=["backbone_rmsd"],
            ),
            "unflattened": DescendantSpec(
                step_name="alignment_rmsd",
                edge_source_role="mobile",
                flatten_metrics=False,
            ),
        },
    )
    assert "pred::nested.confidence" in df.columns
    assert "rmsd::backbone_rmsd" in df.columns
    assert "unflattened::backbone_rmsd" not in df.columns
    assert df.filter(pl.col("artifact_id") == ids["refold_s1"])[
        "rmsd::backbone_rmsd"
    ].to_list() == [pytest.approx(0.412345678901234, abs=1e-15)]

    # multi="list" without explicit artifact_type collects IDs without failing.
    list_df = project_lineage(
        store,
        anchor=AnchorSpec(pipeline_run_id="run-1", step_name="design"),
        descendants={
            "rmsd_ids": DescendantSpec(
                step_name="alignment_rmsd",
                edge_source_role="reference",
                multi="list",
            ),
        },
    )
    assert list_df.schema["rmsd_ids::artifact_id"] == pl.List(pl.String)
    assert "rmsd_ids::backbone_rmsd" not in list_df.columns

    # AncestorSpec omitting artifact_type also auto-flattens metric-only ancestors,
    # while mixed-type hops do not flatten.
    mix_root = tmp_path / "mixed"
    committer = inspection_store(mix_root)
    m_anc = _metric({"alpha": 3.5}, "m_anc.json", 0)
    c_anc = _csv("c0", "c_anc.csv", 0)
    leaf = _csv("leaf", "leaf.csv", 1)
    commit_inspection_attempt(
        str(mix_root),
        committer=committer,
        run_id="mix-run",
        number=0,
        name="sources",
        outputs={"m": [m_anc], "c": [c_anc]},
    )
    commit_inspection_attempt(
        str(mix_root),
        committer=committer,
        run_id="mix-run",
        number=1,
        name="consume",
        inputs={"m": [m_anc], "c": [c_anc]},
        outputs={"out": [leaf]},
    )
    mix_store = ArtifactStore(mix_root, files_root=committer.files_root)

    anc_df = project_lineage(
        mix_store,
        anchor=AnchorSpec(pipeline_run_id="mix-run", step_name="consume"),
        ancestors={
            "metric_parent": AncestorSpec(step_name="sources", role="m"),
            "all_parents": AncestorSpec(step_name="sources", multi="rows"),
        },
    )
    assert anc_df["metric_parent::alpha"].to_list() == [3.5, 3.5]
    assert "all_parents::alpha" not in anc_df.columns


def test_project_lineage_ambiguity_labels_non_output_ancestor_with_origin_step_number(
    tmp_path: Path,
) -> None:
    from artisan.schemas import FileRefArtifact
    from artisan.utils.hashing import compute_content_digest

    delta_root = tmp_path / "store"
    committer = inspection_store(delta_root)
    raw_file = tmp_path / "raw.bin"
    raw_file.write_bytes(b"raw-input")
    pre_admitted = FileRefArtifact.draft(
        str(raw_file), compute_content_digest(b"raw-input"), 9, 0, original_name="raw"
    ).finalize()
    mid = _csv("mid", "mid.csv", 0)
    leaf = _metric({"score": 1.0}, "leaf.json", 1)

    # Step 0 consumes pre_admitted (never an accepted step output) and emits mid.
    commit_inspection_attempt(
        str(delta_root),
        committer=committer,
        run_id="run-1",
        number=0,
        name="ingest_step",
        inputs={"raw": [pre_admitted]},
        outputs={"data": [mid]},
    )
    commit_inspection_attempt(
        str(delta_root),
        committer=committer,
        run_id="run-1",
        number=1,
        name="score_step",
        inputs={"data": [mid]},
        outputs={"metrics": [leaf]},
    )

    store = ArtifactStore(delta_root, files_root=committer.files_root)
    with pytest.raises(LineageAmbiguityError) as exc_info:
        project_lineage(
            store,
            anchor=AnchorSpec(pipeline_run_id="run-1", step_name="score_step"),
            ancestors={"src": AncestorSpec()},
        )
    message = str(exc_info.value)
    assert (
        f"{pre_admitted.artifact_id!r} (origin_step_number=0, step_name=None, role=None)"
        in message
    )
    assert (
        f"{mid.artifact_id!r} (step_number=0, step_name='ingest_step', role='data')"
        in message
    )
