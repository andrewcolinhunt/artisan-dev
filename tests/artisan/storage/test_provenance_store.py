"""Provenance queries walk real accepted chain, branch and diamond relations."""

from __future__ import annotations

import polars as pl
import pytest
from fixtures.retained_inspection import commit_inspection_attempt

from artisan.schemas import CSVArtifact, MetricArtifact
from artisan.storage.core.accepted_membership import ACCEPTED_MEMBERSHIP_SCHEMA
from artisan.storage.core.provenance_store import ProvenanceStore
from artisan.storage.io.retained_commit import RetainedCommitter


def _store(committer: RetainedCommitter) -> ProvenanceStore:
    return ProvenanceStore(
        committer.delta_root,
        fs=committer.fs,
        storage_options=committer.storage_options,
        files_root=committer.files_root,
    )


def test_diamond_walks_deduplicate_and_filter_actual_artifact_types(
    backend_committer: RetainedCommitter,
) -> None:
    root = backend_committer.delta_root
    a, b, c = [
        CSVArtifact.draft(f"x\n{i}\n".encode(), f"data-{i}.csv", i).finalize()
        for i in range(3)
    ]
    d = MetricArtifact.draft({"score": 4}, "score.json", 3).finalize()
    for number, item, parents in ((0, a, []), (1, b, [a]), (2, c, [a]), (3, d, [b, c])):
        commit_inspection_attempt(
            root,
            committer=backend_committer,
            number=number,
            inputs={"data": parents} if parents else {},
            outputs={"output": [item]},
        )
    store = _store(backend_committer)
    assert set(store.get_ancestor_ids(d.artifact_id)) == {
        a.artifact_id,
        b.artifact_id,
        c.artifact_id,
    }
    assert set(store.get_descendant_ids(a.artifact_id)) == {
        b.artifact_id,
        c.artifact_id,
        d.artifact_id,
    }
    assert set(store.get_ancestor_ids(d.artifact_id, ancestor_type="csv")) == {
        a.artifact_id,
        b.artifact_id,
        c.artifact_id,
    }
    assert store.get_ancestor_ids(d.artifact_id, ancestor_type="metric") == []
    assert store.get_descendant_ids(a.artifact_id, descendant_type="metric") == [
        d.artifact_id
    ]
    assert set(store.get_direct_ancestors(d.artifact_id)) == {
        b.artifact_id,
        c.artifact_id,
    }
    assert set(store.get_direct_descendants(a.artifact_id)) == {
        b.artifact_id,
        c.artifact_id,
    }
    assert set(
        store.get_direct_descendants(a.artifact_id, target_artifact_type="csv")
    ) == {
        b.artifact_id,
        c.artifact_id,
    }
    assert (
        store.get_direct_descendants(a.artifact_id, target_artifact_type="metric") == []
    )
    assert set(store.get_direct_descendants_map({a.artifact_id})[a.artifact_id]) == {
        b.artifact_id,
        c.artifact_id,
    }
    assert set(store.get_direct_descendants_map([a.artifact_id])[a.artifact_id]) == {
        b.artifact_id,
        c.artifact_id,
    }
    assert set(store.get_direct_descendants_map((a.artifact_id,))[a.artifact_id]) == {
        b.artifact_id,
        c.artifact_id,
    }
    assert {key: set(value) for key, value in store.load_backward_map().items()} == {
        b.artifact_id: {a.artifact_id},
        c.artifact_id: {a.artifact_id},
        d.artifact_id: {b.artifact_id, c.artifact_id},
    }
    forward = store.load_forward_map()
    assert set(forward[a.artifact_id]) == {b.artifact_id, c.artifact_id}
    assert forward[b.artifact_id] == forward[c.artifact_id] == [d.artifact_id]
    assert store.get_ancestor_ids("f" * 32) == []
    assert store.get_descendant_ids("f" * 32) == []
    assert store.get_ancestor_ids(a.artifact_id) == []
    assert store.get_descendant_ids(d.artifact_id) == []


def test_index_maps_filter_ids_types_steps_and_use_latest_authoritative_names(
    backend_committer: RetainedCommitter,
) -> None:
    root = backend_committer.delta_root
    a = CSVArtifact.draft(b"x\n1\n", "data.csv", 1).finalize()
    b = MetricArtifact.draft({"score": 4}, "score.json", 2).finalize()
    commit_inspection_attempt(
        root,
        committer=backend_committer,
        number=1,
        name="import",
        outputs={"data": [a]},
    )
    commit_inspection_attempt(
        root,
        committer=backend_committer,
        number=2,
        name="measure",
        outputs={"metric": [b]},
    )
    store = _store(backend_committer)
    assert store.load_type_map() == {a.artifact_id: "csv", b.artifact_id: "metric"}
    assert store.load_type_map([a.artifact_id, "f" * 32]) == {a.artifact_id: "csv"}
    assert store.load_step_map() == {a.artifact_id: 1, b.artifact_id: 2}
    assert store.get_artifact_step_number(b.artifact_id) == 2
    assert store.get_artifact_step_number("f" * 32) is None
    assert store.get_step_range([a.artifact_id, b.artifact_id, "f" * 32]) == (1, 2)
    assert store.get_step_range([]) is None
    assert store.load_artifact_ids_by_type("csv", step_numbers=[1]) == {a.artifact_id}
    assert store.load_artifact_ids_by_type("csv", step_numbers=[2]) == set()
    assert (
        store.load_artifact_ids_by_type("metric", artifact_ids=[a.artifact_id]) == set()
    )
    assert store.load_step_name_map("source-run") == {1: "import", 2: "measure"}
    commit_inspection_attempt(
        root, committer=backend_committer, number=2, name="retry", status="pending"
    )
    assert store.load_step_name_map("source-run") == {1: "import", 2: "retry"}


def test_empty_provenance_queries_are_empty(
    backend_committer: RetainedCommitter,
) -> None:
    store = _store(backend_committer)
    assert store.load_backward_map() == store.load_forward_map() == {}
    assert store.load_type_map() == store.load_step_map() == {}
    assert store.get_direct_ancestors("f" * 32) == []
    assert store.get_direct_descendants("f" * 32) == []
    assert store.get_direct_descendants_map({"f" * 32}) == {}
    assert store.get_direct_descendants_map([]) == {}
    assert store.load_step_name_map() == {}
    assert store.load_artifact_ids_by_type("metric") == set()
    membership = store.load_accepted_membership_df()
    assert membership.is_empty()
    assert dict(membership.schema) == ACCEPTED_MEMBERSHIP_SCHEMA
    assert store.trace_ancestors_df([]).is_empty()
    assert store.trace_descendants_df([]).is_empty()


def test_load_accepted_membership_df_multi_run_roles_and_reuse(
    backend_committer: RetainedCommitter,
) -> None:
    root = backend_committer.delta_root
    a = CSVArtifact.draft(b"x\n1\n", "a.csv", 0).finalize()
    b = MetricArtifact.draft({"score": 1.0}, "b.json", 1).finalize()
    c = CSVArtifact.draft(b"x\n2\n", "c.csv", 0).finalize()

    step0_run1, exec0_run1 = commit_inspection_attempt(
        root,
        committer=backend_committer,
        run_id="run-1",
        number=0,
        name="ingest_alpha",
        outputs={"primary": [a], "alias": [a]},
    )
    step1_run1, _ = commit_inspection_attempt(
        root,
        committer=backend_committer,
        run_id="run-1",
        number=1,
        name="score_alpha",
        inputs={"data": [a]},
        outputs={"metrics": [b]},
    )
    # Run 2 uses conflicting step names at step 0 and reuses step 0's execution at step 2
    commit_inspection_attempt(
        root,
        committer=backend_committer,
        run_id="run-2",
        number=0,
        name="ingest_beta",
        outputs={"primary": [c]},
    )
    commit_inspection_attempt(
        root,
        committer=backend_committer,
        run_id="run-2",
        number=2,
        name="reused_alpha",
        reused_execution_id=exec0_run1,
    )

    store = _store(backend_committer)
    # Explicit pipeline_run_id on load_accepted_artifact_ids_by_step
    assert store.load_accepted_artifact_ids_by_step("csv", pipeline_run_id="run-1") == {
        0: {a.artifact_id}
    }
    assert store.load_accepted_artifact_ids_by_step("csv", pipeline_run_id="run-2") == {
        0: {c.artifact_id},
        2: {a.artifact_id},
    }
    # Default selects latest run (run-2)
    assert store.load_accepted_artifact_ids_by_step("csv") == {
        0: {c.artifact_id},
        2: {a.artifact_id},
    }

    run1_df = store.load_accepted_membership_df(pipeline_run_id="run-1")
    assert dict(run1_df.schema) == ACCEPTED_MEMBERSHIP_SCHEMA
    assert run1_df.select(
        "step_number",
        "step_name",
        "step_run_id",
        "role",
        "artifact_type",
        "artifact_id",
        "origin_step_number",
    ).rows() == [
        (0, "ingest_alpha", step0_run1, "alias", "csv", a.artifact_id, 0),
        (0, "ingest_alpha", step0_run1, "primary", "csv", a.artifact_id, 0),
        (1, "score_alpha", step1_run1, "metrics", "metric", b.artifact_id, 1),
    ]

    # Run 2 preserves distinct step name at step 0 and original origin_step_number=0 on reused step 2
    run2_df = store.load_accepted_membership_df(pipeline_run_id="run-2")
    assert run2_df.select(
        "step_number", "step_name", "role", "artifact_id", "origin_step_number"
    ).rows() == [
        (0, "ingest_beta", "primary", c.artifact_id, 0),
        (2, "reused_alpha", "alias", a.artifact_id, 0),
        (2, "reused_alpha", "primary", a.artifact_id, 0),
    ]

    # Filter combinations
    filtered = store.load_accepted_membership_df(
        pipeline_run_id="run-2",
        step_names=["reused_alpha"],
        role="primary",
        artifact_type="csv",
    )
    assert filtered["artifact_id"].to_list() == [a.artifact_id]
    assert store.load_accepted_membership_df(pipeline_run_id="run-1", step_numbers=[1])[
        "artifact_id"
    ].to_list() == [b.artifact_id]
    missing = store.load_accepted_membership_df(pipeline_run_id="nonexistent")
    assert missing.is_empty()
    assert dict(missing.schema) == ACCEPTED_MEMBERSHIP_SCHEMA


def test_trace_ancestors_and_descendants_df_semantics_and_single_scan(
    backend_committer: RetainedCommitter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = backend_committer.delta_root
    # Graph:
    #   design (csv) -> direct_metric (metric) -> hop2_metric (metric) [2-hop via non-stopped type]
    #   design (csv) -> child_a (csv) -> child_metric (metric)         [2-hop across child csv]
    #   design (csv) -> child_b (csv) -> join_metric (metric)
    #   child_a (csv) -> join_metric (metric)                          [diamond into join_metric]
    design = CSVArtifact.draft(b"v\n0\n", "design.csv", 0).finalize()
    child_a = CSVArtifact.draft(b"v\n1\n", "child_a.csv", 1).finalize()
    child_b = CSVArtifact.draft(b"v\n2\n", "child_b.csv", 1).finalize()
    direct_metric = MetricArtifact.draft({"s": 1}, "direct.json", 1).finalize()
    hop2_metric = MetricArtifact.draft({"s": 2}, "hop2_m.json", 2).finalize()
    child_metric = MetricArtifact.draft({"s": 3}, "child_m.json", 2).finalize()
    join_metric = MetricArtifact.draft({"s": 4}, "join_m.json", 2).finalize()

    commit_inspection_attempt(
        root, committer=backend_committer, number=0, outputs={"out": [design]}
    )
    _, exec_direct = commit_inspection_attempt(
        root,
        committer=backend_committer,
        number=1,
        inputs={"src": [design]},
        outputs={"metric": [direct_metric]},
    )
    commit_inspection_attempt(
        root,
        committer=backend_committer,
        number=2,
        inputs={"src": [design]},
        outputs={"child": [child_a, child_b]},
    )
    _, exec_hop2 = commit_inspection_attempt(
        root,
        committer=backend_committer,
        number=3,
        inputs={"metric": [direct_metric]},
        outputs={"metric": [hop2_metric]},
    )
    commit_inspection_attempt(
        root,
        committer=backend_committer,
        number=4,
        inputs={"src": [child_a]},
        outputs={"metric": [child_metric]},
    )
    commit_inspection_attempt(
        root,
        committer=backend_committer,
        number=5,
        inputs={"a": [child_a], "b": [child_b]},
        outputs={"metric": [join_metric]},
    )

    store = _store(backend_committer)

    # Full parity with get_ancestor_ids / get_descendant_ids
    anc_all = store.trace_ancestors_df(
        [join_metric.artifact_id, hop2_metric.artifact_id]
    )
    assert set(
        anc_all.filter(pl.col("artifact_id") == join_metric.artifact_id)[
            "ancestor_id"
        ].to_list()
    ) == set(store.get_ancestor_ids(join_metric.artifact_id))
    assert set(
        anc_all.filter(pl.col("artifact_id") == hop2_metric.artifact_id)[
            "ancestor_id"
        ].to_list()
    ) == set(store.get_ancestor_ids(hop2_metric.artifact_id))

    # Ties preserved with exact min_hops
    join_anc = anc_all.filter(pl.col("artifact_id") == join_metric.artifact_id)
    assert dict(
        zip(
            join_anc["ancestor_id"].to_list(),
            join_anc["min_hops"].to_list(),
            strict=True,
        )
    ) == {
        child_a.artifact_id: 1,
        child_b.artifact_id: 1,
        design.artifact_id: 2,
    }

    # stop_at_types=("csv",): traverses design -> direct_metric -> hop2_metric (2 hops)
    # without crossing child_a/child_b (csv) into child_metric or join_metric
    scoped_metrics = store.trace_descendants_df(
        [design.artifact_id],
        descendant_type="metric",
        stop_at_types=("csv",),
    )
    assert dict(
        zip(
            scoped_metrics["descendant_id"].to_list(),
            scoped_metrics["min_hops"].to_list(),
            strict=True,
        )
    ) == {
        direct_metric.artifact_id: 1,
        hop2_metric.artifact_id: 2,
    }

    # stop_at_types=("csv",) backward from join_metric stops at child_a/child_b (not design)
    nearest_csv = store.trace_ancestors_df(
        [join_metric.artifact_id],
        ancestor_type="csv",
        stop_at_types=("csv",),
    )
    assert set(nearest_csv["ancestor_id"].to_list()) == {
        child_a.artifact_id,
        child_b.artifact_id,
    }

    # include_self and max_depth
    self_and_one = store.trace_descendants_df(
        pl.Series([design.artifact_id]),
        include_self=True,
        max_depth=1,
    )
    assert dict(
        zip(
            self_and_one["descendant_id"].to_list(),
            self_and_one["min_hops"].to_list(),
            strict=True,
        )
    ) == {
        design.artifact_id: 0,
        direct_metric.artifact_id: 1,
        child_a.artifact_id: 1,
        child_b.artifact_id: 1,
    }
    depth_zero = store.trace_ancestors_df(
        [design.artifact_id], include_self=True, max_depth=0
    )
    assert depth_zero.rows() == [(design.artifact_id, design.artifact_id, "csv", 0)]
    assert store.trace_ancestors_df([design.artifact_id], max_depth=0).is_empty()

    # execution_ids scoping
    exec_scoped = store.trace_descendants_df(
        [design.artifact_id],
        descendant_type="metric",
        execution_ids={exec_direct, exec_hop2},
    )
    assert set(exec_scoped["descendant_id"].to_list()) == {
        direct_metric.artifact_id,
        hop2_metric.artifact_id,
    }
    assert store.trace_descendants_df([design.artifact_id], execution_ids=[]).is_empty()

    # Mixed StrEnum and plain str stop_at_types must coerce cleanly for Polars is_in
    from artisan.schemas.artifact.types import ArtifactTypes

    mixed_stop = store.trace_descendants_df(
        [design.artifact_id],
        descendant_type="metric",
        stop_at_types=(ArtifactTypes.CONFIG, "csv"),
    )
    assert set(mixed_stop["descendant_id"].to_list()) == {
        direct_metric.artifact_id,
        hop2_metric.artifact_id,
    }

    # Validation errors
    with pytest.raises(TypeError, match="bare string"):
        store.trace_ancestors_df(design.artifact_id)
    with pytest.raises(TypeError, match="bare string"):
        store.trace_descendants_df([design.artifact_id], stop_at_types="csv")
    with pytest.raises(ValueError, match="non-negative"):
        store.trace_ancestors_df([design.artifact_id], max_depth=-1)

    # The edges are read once for many seed IDs
    edge_scans = 0
    original_scan = ProvenanceStore._artifact_edges

    def counting_scan(self, *, direct):
        nonlocal edge_scans
        edge_scans += 1
        return original_scan(self, direct=direct)

    monkeypatch.setattr(ProvenanceStore, "_artifact_edges", counting_scan)
    store.trace_ancestors_df(
        [
            join_metric.artifact_id,
            child_metric.artifact_id,
            hop2_metric.artifact_id,
            direct_metric.artifact_id,
        ]
    )
    assert edge_scans == 1


def test_accepted_lineage_separates_the_producers_of_equal_content(
    backend_committer: RetainedCommitter,
) -> None:
    first, second = (
        CSVArtifact.draft(f"x\n{i}\n".encode(), f"data-{i}.csv", 0).finalize()
        for i in range(2)
    )
    shared = MetricArtifact.draft({"score": 1}, "score.json", 1).finalize()
    for number, item, parents in (
        (0, first, []),
        (1, second, []),
        (2, shared, [first]),
        (3, shared, [second]),
    ):
        commit_inspection_attempt(
            backend_committer.delta_root,
            committer=backend_committer,
            number=number,
            inputs={"data": parents} if parents else {},
            outputs={"output": [item]},
        )
    store = _store(backend_committer)
    lineage = store.load_accepted_lineage(before_step=4)
    scored = lineage.outputs.join(lineage.parents, on="output_id")
    assert scored.select("step_number", "parent_artifact_id", "artifact_id").sort(
        "step_number"
    ).rows() == [
        (2, first.artifact_id, shared.artifact_id),
        (3, second.artifact_id, shared.artifact_id),
    ]


@pytest.mark.parametrize("bad_input", [{"a" * 32}, ["a" * 32], ("a" * 32,), b"a" * 32])
def test_get_direct_descendants_rejects_non_string_and_points_to_map(
    backend_committer: RetainedCommitter,
    bad_input: object,
) -> None:
    store = _store(backend_committer)
    with pytest.raises(TypeError, match=r"single str.*get_direct_descendants_map"):
        store.get_direct_descendants(bad_input)  # type: ignore[arg-type]


@pytest.mark.parametrize("bad_input", ["a" * 32, "", b"a" * 32, b""])
def test_get_direct_descendants_map_rejects_single_string_or_bytes(
    backend_committer: RetainedCommitter,
    bad_input: str | bytes,
) -> None:
    store = _store(backend_committer)
    with pytest.raises(
        TypeError, match=r"collection of artifact IDs.*get_direct_descendants"
    ):
        store.get_direct_descendants_map(bad_input)  # type: ignore[arg-type]


def test_provenance_store_accepts_pathlike_roots(tmp_path) -> None:
    from fixtures.retained_inspection import inspection_store

    delta_root = tmp_path / "delta"
    committer = inspection_store(delta_root)
    store = ProvenanceStore(delta_root, fs=committer.fs, files_root=tmp_path / "files")
    assert store.base_path == str(delta_root)
    assert store.files_root == str(tmp_path / "files")
