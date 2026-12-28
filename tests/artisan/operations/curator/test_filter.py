"""Unit tests for the Filter operation (metric matching by lineage).

Tests cover:
- Class attributes (hydrate_inputs, etc.)
- Single and multi-criterion evaluation (all operators)
- Metric matching (nearest items, measured ancestors, the ``metrics`` input)
- Step disambiguation (step/step_number fields on Criterion)
- Collision detection (same field from multiple steps)
- Conflicting, missing, null and non-finite values
- Edge cases (empty criteria, unknown field or step, empty passthrough)
- Chunked evaluation (chunk_size parameter, boundary tests, diagnostics)
- Passthrough failures mode
- Nested metric values
"""

from __future__ import annotations

import json
import logging
from unittest.mock import Mock, patch

import polars as pl
import pytest

from artisan.operations.curator.filter import (
    Criterion,
    Filter,
    _criterion_to_expr,
)
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.storage.core.accepted_lineage import (
    OUTPUTS_SCHEMA,
    PARENTS_SCHEMA,
    AcceptedLineage,
)


def pad_id(short_id: str) -> str:
    """Pad a short ID to 32 characters for valid artifact_id."""
    return short_id.ljust(32, "0")[:32]


def _df(ids: list[str]) -> pl.DataFrame:
    """Create a DataFrame with artifact_id column."""
    return pl.DataFrame({"artifact_id": ids}, schema={"artifact_id": pl.String})


def _make_inputs(roles: dict[str, list[str]]) -> dict[str, pl.DataFrame]:
    """Build dict[str, pl.DataFrame] from {role: [short_ids]}."""
    return {role: _df([pad_id(sid) for sid in ids]) for role, ids in roles.items()}


def _make_metrics_df(
    metric_map: dict[str, dict],
) -> pl.DataFrame:
    """Build a load_metrics_df-style DataFrame from {metric_id: values_dict}.

    Returns DataFrame with artifact_id (Utf8) and content (Binary).
    """
    if not metric_map:
        return pl.DataFrame(schema={"artifact_id": pl.String, "content": pl.Binary})
    rows = [
        {"artifact_id": mid, "content": json.dumps(vals).encode("utf-8")}
        for mid, vals in metric_map.items()
    ]
    return pl.DataFrame(rows, schema={"artifact_id": pl.String, "content": pl.Binary})


def _build_forward_walk_store(
    step_map: dict[str, int],
    edges: list[tuple[str, str]],
    metric_values: dict[str, dict],
    *,
    step_name_map: dict[int, str] | None = None,
    other_run_edges: list[tuple[str, str]] = (),
    input_edges: list[tuple[str, str]] = (),
    passed_along: list[tuple[int, str]] = (),
) -> Mock:
    """Build a mock artifact store for one run whose steps each ran once.

    Args:
        step_map: {artifact_id: step_number} for this run's accepted outputs.
        edges: (source, target) links recorded by the step of the target.
        metric_values: {metric_artifact_id: values_dict} for load_metrics_df.
        step_name_map: {step_number: step_name} for load_step_name_map.
        other_run_edges: Links that only an execution of another run recorded.
        input_edges: Links recorded by the execution behind the metrics input.
            A given metric without any is a bare artifact ID.
        passed_along: (step_number, artifact_id) for steps that accepted an
            output of an earlier step again.
    """
    store = Mock()
    store.given = {}
    store.links = [
        *((f"step-{step_map[target]}", source, target) for source, target in edges),
        *(("other-run", *edge) for edge in other_run_edges),
        *(("input", *edge) for edge in input_edges),
    ]

    def output_id(artifact_id: str) -> str:
        number = step_map.get(artifact_id)
        owner = "other-run" if number is None else f"step-{number}"
        return f"{owner}:{artifact_id}"

    def load_accepted_lineage(*, before_step: int) -> AcceptedLineage:
        given = {aid for owner, _, aid in store.links if owner == "input"}
        metric_ids = {
            aid: f"input:{aid}" if aid in given else aid
            for aid in store.given.get("metrics", ())
        }
        accepted = [
            *((number, output_id(aid)) for aid, number in step_map.items()),
            *((number, output_id(aid)) for number, aid in passed_along),
            *(
                (int(owner.removeprefix("step-")), f"{owner}:{aid}")
                for owner, _, aid in store.links
                if owner.startswith("step-")
            ),
        ]
        rows = [
            *(
                (number, None, item)
                for number, item in accepted
                if number < before_step
            ),
            *(
                (None, "passthrough", output_id(aid))
                for aid in store.given.get("passthrough", ())
            ),
            *((None, "metrics", item) for item in metric_ids.values()),
        ]
        outputs = [
            (
                number,
                role,
                "metric" if item.split(":")[-1] in metric_values else "data",
                item.split(":")[-1],
                item,
            )
            for number, role, item in rows
        ]
        parents = [
            (used_as, f"{owner}:{target}", output_id(source), source)
            for owner, source, target in store.links
            for used_as in {f"{owner}:{target}", metric_ids.get(target, target)}
            if used_as in {f"{owner}:{target}", target}
        ]
        return AcceptedLineage(
            outputs=pl.DataFrame(outputs, schema=OUTPUTS_SCHEMA, orient="row").unique(),
            parents=pl.DataFrame(parents, schema=PARENTS_SCHEMA, orient="row"),
        )

    store.provenance.load_accepted_lineage.side_effect = load_accepted_lineage
    metrics_df = _make_metrics_df(metric_values)
    store.load_metrics_df.side_effect = lambda ids: metrics_df.filter(
        pl.col("artifact_id").is_in(ids)
    )
    store.provenance.load_step_name_map.return_value = {
        number: f"step_{number}" for number in step_map.values()
    } | (step_name_map or {})
    return store


@pytest.fixture
def lineage_store():
    """Create a mock artifact store with a standard provenance graph.

    Provenance graph::

        Step 0: root_a --------- root_b
                |                |
        Step 1: pt_a             pt_b
               /    \\          /    \\
        Step 2: m_qa  m_la    m_qb  m_lb

    pt_a -> m_qa (score=0.9, n_chainbreaks=0) and m_la (component_score=0.08)
    pt_b -> m_qb (score=0.3, n_chainbreaks=2) and m_lb (component_score=0.04)
    """
    ids = {
        "root_a": pad_id("root_a"),
        "root_b": pad_id("root_b"),
        "pt_a": pad_id("pt_a"),
        "pt_b": pad_id("pt_b"),
        "m_qa": pad_id("m_qa"),
        "m_la": pad_id("m_la"),
        "m_qb": pad_id("m_qb"),
        "m_lb": pad_id("m_lb"),
    }

    step_map = {
        ids["root_a"]: 0,
        ids["root_b"]: 0,
        ids["pt_a"]: 1,
        ids["pt_b"]: 1,
        ids["m_qa"]: 2,
        ids["m_la"]: 2,
        ids["m_qb"]: 2,
        ids["m_lb"]: 2,
    }

    edges = [
        (ids["root_a"], ids["pt_a"]),
        (ids["root_b"], ids["pt_b"]),
        (ids["pt_a"], ids["m_qa"]),
        (ids["pt_a"], ids["m_la"]),
        (ids["pt_b"], ids["m_qb"]),
        (ids["pt_b"], ids["m_lb"]),
    ]

    metric_values = {
        ids["m_qa"]: {"score": 0.9, "n_chainbreaks": 0},
        ids["m_la"]: {"component_score": 0.08},
        ids["m_qb"]: {"score": 0.3, "n_chainbreaks": 2},
        ids["m_lb"]: {"component_score": 0.04},
    }

    store = _build_forward_walk_store(
        step_map,
        edges,
        metric_values,
        step_name_map={0: "generator", 1: "passthrough_step", 2: "metric_calc"},
    )
    store._ids = ids

    return store


class TestFilterClassAttributes:
    """Tests for Filter class attributes."""

    def test_has_correct_name(self):
        assert Filter.name == "filter"

    def test_has_description(self):
        assert Filter.description is not None

    def test_hydrate_inputs_false(self):
        assert Filter.hydrate_inputs is False

    def test_passthrough_output_spec(self):
        assert "passthrough" in Filter.outputs
        assert Filter.outputs["passthrough"].artifact_type == ArtifactTypes.ANY
        assert Filter.outputs["passthrough"].required is False

    def test_passthrough_input_declared(self):
        assert "passthrough" in Filter.inputs
        assert Filter.inputs["passthrough"].artifact_type == ArtifactTypes.ANY
        assert Filter.inputs["passthrough"].required is True

    def test_no_runtime_defined_inputs(self):
        assert not getattr(Filter, "runtime_defined_inputs", False)

    def test_metrics_input_is_optional_and_may_differ_in_length(self):
        assert Filter.inputs["metrics"].artifact_type == ArtifactTypes.METRIC
        assert Filter.inputs["metrics"].required is False
        assert Filter.independent_input_streams is True


class TestFilterSingleCriterion:
    """Tests for single criterion evaluation."""

    def test_single_criterion_pass(self, lineage_store):
        """One metric, one criterion that passes."""
        ids = lineage_store._ids
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)]
            )
        )

        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a"]}),
            step_number=9,
            artifact_store=lineage_store,
        )

        assert result.success
        assert ids["pt_a"] in result.passthrough["passthrough"]

    def test_single_criterion_fail(self, lineage_store):
        """One metric, one criterion that fails -> empty."""
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.95)]
            )
        )

        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a"]}),
            step_number=9,
            artifact_store=lineage_store,
        )

        assert result.success
        assert len(result.passthrough["passthrough"]) == 0


class TestFilterMultipleArtifacts:
    """Tests for filtering multiple artifacts."""

    def test_mixed_pass_fail(self, lineage_store):
        """Some pass, some fail -> correct subset."""
        ids = lineage_store._ids
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)]
            )
        )

        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a", "pt_b"]}),
            step_number=9,
            artifact_store=lineage_store,
        )

        assert result.success
        passed = result.passthrough["passthrough"]
        assert ids["pt_a"] in passed
        assert ids["pt_b"] not in passed


class TestFilterAllOperators:
    """Tests for all comparison operators."""

    @pytest.fixture
    def simple_store(self):
        """Simple store with one passthrough and one metric."""
        pt_id = pad_id("pt")
        m_id = pad_id("met")

        step_map = {pt_id: 0, m_id: 1}
        edges = [(pt_id, m_id)]
        metric_values = {m_id: {"val": 10}}

        store = _build_forward_walk_store(step_map, edges, metric_values)
        store._pt_id = pt_id
        store._m_id = m_id
        return store

    @pytest.mark.parametrize(
        ("op_name", "threshold", "expected_pass"),
        [
            ("gt", 9, True),
            ("gt", 10, False),
            ("ge", 10, True),
            ("ge", 11, False),
            ("lt", 11, True),
            ("lt", 10, False),
            ("le", 10, True),
            ("le", 9, False),
            ("eq", 10, True),
            ("eq", 9, False),
            ("ne", 9, True),
            ("ne", 10, False),
        ],
    )
    def test_operator(self, simple_store, op_name, threshold, expected_pass):
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="val", operator=op_name, value=threshold)]
            )
        )
        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt"]}),
            step_number=9,
            artifact_store=simple_store,
        )
        passed = result.passthrough["passthrough"]
        if expected_pass:
            assert len(passed) == 1
        else:
            assert len(passed) == 0


class TestFilterEdgeCases:
    """Tests for edge cases."""

    def test_empty_criteria_passes_all(self, lineage_store):
        """No criteria -> all passthrough artifacts pass."""
        ids = lineage_store._ids
        op = Filter(params=Filter.Params(criteria=[]))

        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a"]}),
            step_number=9,
            artifact_store=lineage_store,
        )

        assert result.success
        assert ids["pt_a"] in result.passthrough["passthrough"]

    def test_missing_field_raises(self, lineage_store):
        """An unknown field raises and lists the fields that exist."""
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="nonexistent", operator="gt", value=0.5)]
            )
        )

        with pytest.raises(
            ValueError,
            match="has the field 'nonexistent'. Fields: component_score, n_chainbreaks, score",
        ):
            op.execute_curator(
                inputs=_make_inputs({"passthrough": ["pt_a"]}),
                step_number=9,
                artifact_store=lineage_store,
            )

    def test_empty_passthrough_returns_empty(self, lineage_store):
        """Zero passthrough inputs -> empty result."""
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)]
            )
        )

        result = op.execute_curator(
            inputs={"passthrough": _df([])},
            step_number=9,
            artifact_store=lineage_store,
        )

        assert result.success
        assert len(result.passthrough["passthrough"]) == 0

    def test_missing_passthrough_raises(self, lineage_store):
        """No passthrough role -> ValueError."""
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0)]
            )
        )

        with pytest.raises(ValueError, match="passthrough"):
            op.execute_curator(
                inputs=_make_inputs({"other": ["m_qa"]}),
                step_number=9,
                artifact_store=lineage_store,
            )

    def test_no_metrics_raises(self):
        """Items without any metrics to judge them raise."""
        pt_id = pad_id("pt")
        store = _build_forward_walk_store(
            step_map={pt_id: 0},
            edges=[],
            metric_values={},
        )

        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0)]
            )
        )

        with pytest.raises(ValueError, match="there are no metrics"):
            op.execute_curator(
                inputs=_make_inputs({"passthrough": ["pt"]}),
                step_number=9,
                artifact_store=store,
            )


class TestCriterionToExpr:
    """Tests for _criterion_to_expr vectorized evaluation."""

    @pytest.mark.parametrize(
        ("op_name", "threshold", "values", "expected"),
        [
            ("gt", 5, [3, 5, 7], [False, False, True]),
            ("ge", 5, [3, 5, 7], [False, True, True]),
            ("lt", 5, [3, 5, 7], [True, False, False]),
            ("le", 5, [3, 5, 7], [True, True, False]),
            ("eq", 5, [3, 5, 7], [False, True, False]),
            ("ne", 5, [3, 5, 7], [True, False, True]),
        ],
    )
    def test_operator_expr(self, op_name, threshold, values, expected):
        """Each operator produces correct boolean column."""
        c = Criterion(metric="x", operator=op_name, value=threshold)
        df = pl.DataFrame({"x": values})
        result = df.select(_criterion_to_expr(c).alias("result"))
        assert result["result"].to_list() == expected

    def test_null_handling(self):
        """Null values produce null (not True/False)."""
        c = Criterion(metric="x", operator="gt", value=5)
        df = pl.DataFrame({"x": [None, 7, None]})
        result = df.select(_criterion_to_expr(c).fill_null(False).alias("result"))
        assert result["result"].to_list() == [False, True, False]


class TestFilterDiagnosticsMetadata:
    """Tests for diagnostics populated in PassthroughResult.metadata."""

    def test_diagnostics_populated_in_metadata(self, lineage_store):
        """'diagnostics' key in result.metadata."""
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)]
            )
        )
        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a", "pt_b"]}),
            step_number=9,
            artifact_store=lineage_store,
        )
        assert "diagnostics" in result.metadata
        assert "version" not in result.metadata["diagnostics"]

    def test_diagnostics_counts(self, lineage_store):
        """total_input=2, total_metrics_discovered>0, total_passed=1."""
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)]
            )
        )
        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a", "pt_b"]}),
            step_number=9,
            artifact_store=lineage_store,
        )
        diag = result.metadata["diagnostics"]
        assert diag["total_input"] == 2
        assert diag["total_metrics_discovered"] > 0
        assert diag["total_passed"] == 1

    def test_diagnostics_criteria_stats(self, lineage_store):
        """Check metric, pass_count, and stats."""
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)]
            )
        )
        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a", "pt_b"]}),
            step_number=9,
            artifact_store=lineage_store,
        )
        crit = result.metadata["diagnostics"]["criteria"][0]
        assert crit["metric"] == "score"
        assert crit["pass_count"] == 1
        assert crit["stats"]["min"] == pytest.approx(0.3)
        assert crit["stats"]["max"] == pytest.approx(0.9)

    def test_diagnostics_funnel(self, lineage_store):
        """Funnel entries: All matched, then one per criterion."""
        op = Filter(
            params=Filter.Params(
                criteria=[
                    Criterion(metric="score", operator="ge", value=0.3),
                    Criterion(metric="n_chainbreaks", operator="eq", value=0),
                ]
            )
        )
        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a", "pt_b"]}),
            step_number=9,
            artifact_store=lineage_store,
        )
        funnel = result.metadata["diagnostics"]["funnel"]
        assert len(funnel) == 3
        assert funnel[0]["label"] == "All evaluated"
        assert funnel[0]["count"] == 2
        assert funnel[1]["count"] == 2
        assert funnel[1]["eliminated"] == 0
        assert funnel[2]["count"] == 1
        assert funnel[2]["eliminated"] == 1

    def test_diagnostics_empty_criteria(self, lineage_store):
        """Empty criteria -> all passthrough pass, empty criteria list."""
        op = Filter(params=Filter.Params(criteria=[]))
        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a"]}),
            step_number=9,
            artifact_store=lineage_store,
        )
        diag = result.metadata["diagnostics"]
        assert diag["criteria"] == []
        assert diag["total_passed"] == 1

    def test_diagnostics_all_filtered_out(self, lineage_store):
        """Impossible threshold -> total_passed=0, pass_count=0."""
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=999)]
            )
        )
        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a", "pt_b"]}),
            step_number=9,
            artifact_store=lineage_store,
        )
        diag = result.metadata["diagnostics"]
        assert diag["total_passed"] == 0
        assert diag["criteria"][0]["pass_count"] == 0

    def test_diagnostics_missing_value_pass_count_zero(self, lineage_store):
        """A field that is present but null -> pass_count=0 and no statistics."""
        ids = lineage_store._ids
        lineage_store.load_metrics_df.side_effect = lambda _ids: _make_metrics_df(
            {ids["m_qa"]: {"score": None}, ids["m_la"]: {}}
        )
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0)]
            )
        )
        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a"]}),
            step_number=9,
            artifact_store=lineage_store,
        )
        assert result.passthrough["passthrough"] == []
        diag = result.metadata["diagnostics"]
        assert diag["criteria"][0]["pass_count"] == 0
        assert diag["criteria"][0]["stats"] == {}

    def test_diagnostics_total_evaluated(self, lineage_store):
        """total_evaluated reflects number of evaluable rows in wide_df."""
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)]
            )
        )
        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a", "pt_b"]}),
            step_number=9,
            artifact_store=lineage_store,
        )
        diag = result.metadata["diagnostics"]
        assert diag["total_evaluated"] == 2

    def test_diagnostics_full_dict_golden(self, lineage_store):
        """Full diagnostics dict is byte-for-byte stable (multi-criterion)."""
        op = Filter(
            params=Filter.Params(
                criteria=[
                    Criterion(metric="score", operator="ge", value=0.3),
                    Criterion(metric="n_chainbreaks", operator="eq", value=0),
                ]
            )
        )
        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a", "pt_b"]}),
            step_number=9,
            artifact_store=lineage_store,
        )
        assert result.metadata["diagnostics"] == {
            "total_input": 2,
            "total_evaluated": 2,
            "total_metrics_discovered": 4,
            "total_passed": 1,
            "metric_sources": [
                {"step_number": 2, "step_name": "metric_calc", "metric_count": 4}
            ],
            "criteria": [
                {
                    "metric": "score",
                    "operator": "ge",
                    "value": 0.3,
                    "pass_count": 2,
                    "resolved_from_step": 2,
                    "uses_ancestor_metrics": False,
                    "stats": {"min": 0.3, "max": 0.9, "mean": 0.6},
                },
                {
                    "metric": "n_chainbreaks",
                    "operator": "eq",
                    "value": 0,
                    "pass_count": 1,
                    "resolved_from_step": 2,
                    "uses_ancestor_metrics": False,
                    "stats": {"min": 0.0, "max": 2.0, "mean": 1.0},
                },
            ],
            "funnel": [
                {"label": "All evaluated", "count": 2},
                {"label": "+ score ge 0.3", "count": 2, "eliminated": 0},
                {"label": "+ n_chainbreaks eq 0", "count": 1, "eliminated": 1},
            ],
        }

    def test_diagnostics_empty_full_dict_golden(self, lineage_store):
        """Full diagnostics dict is stable for the no-criteria path."""
        op = Filter(params=Filter.Params(criteria=[]))
        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a", "pt_b"]}),
            step_number=9,
            artifact_store=lineage_store,
        )
        assert result.metadata["diagnostics"] == {
            "total_input": 2,
            "total_evaluated": 2,
            "total_metrics_discovered": 0,
            "total_passed": 2,
            "metric_sources": [],
            "criteria": [],
            "funnel": [{"label": "All evaluated", "count": 2}],
        }

    def test_diagnostics_passthrough_failures_full_dict_golden(self, lineage_store):
        """Full diagnostics dict is stable with passthrough_failures set."""
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)],
                passthrough_failures=True,
            )
        )
        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a", "pt_b"]}),
            step_number=9,
            artifact_store=lineage_store,
        )
        assert result.metadata["diagnostics"] == {
            "total_input": 2,
            "total_evaluated": 2,
            "total_metrics_discovered": 4,
            "total_passed": 1,
            "metric_sources": [
                {"step_number": 2, "step_name": "metric_calc", "metric_count": 4}
            ],
            "criteria": [
                {
                    "metric": "score",
                    "operator": "gt",
                    "value": 0.5,
                    "pass_count": 1,
                    "resolved_from_step": 2,
                    "uses_ancestor_metrics": False,
                    "stats": {"min": 0.3, "max": 0.9, "mean": 0.6},
                }
            ],
            "funnel": [
                {"label": "All evaluated", "count": 2},
                {"label": "+ score gt 0.5", "count": 1, "eliminated": 1},
            ],
            "passthrough_failures": True,
        }


class TestForwardMetricDiscovery:
    """Tests for forward walk metric discovery."""

    def test_single_hop_discovery(self):
        """Forward walk finds metrics one hop from passthrough."""
        pt_id = pad_id("pt")
        m_id = pad_id("met")

        store = _build_forward_walk_store(
            step_map={pt_id: 0, m_id: 1},
            edges=[(pt_id, m_id)],
            metric_values={m_id: {"score": 0.9}},
        )

        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)]
            )
        )
        result = op.execute_curator(
            inputs={"passthrough": _df([pt_id])},
            step_number=9,
            artifact_store=store,
        )

        assert result.success
        assert pt_id in result.passthrough["passthrough"]

    def test_multi_hop_discovery(self):
        """Forward walk finds metrics multiple hops from passthrough."""
        pt_id = pad_id("pt")
        mid_id = pad_id("mid")
        m_id = pad_id("met")

        store = _build_forward_walk_store(
            step_map={pt_id: 0, mid_id: 1, m_id: 2},
            edges=[(pt_id, mid_id), (mid_id, m_id)],
            metric_values={m_id: {"score": 0.9}},
        )

        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)]
            )
        )
        result = op.execute_curator(
            inputs={"passthrough": _df([pt_id])},
            step_number=9,
            artifact_store=store,
        )

        assert result.success
        assert pt_id in result.passthrough["passthrough"]

    def test_multiple_metric_sources_no_collision(self, lineage_store):
        """Multiple metrics with different fields merge without collision."""
        ids = lineage_store._ids
        op = Filter(
            params=Filter.Params(
                criteria=[
                    Criterion(metric="score", operator="ge", value=0.9),
                    Criterion(metric="component_score", operator="ge", value=0.06),
                ]
            )
        )

        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a"]}),
            step_number=9,
            artifact_store=lineage_store,
        )

        assert result.success
        assert ids["pt_a"] in result.passthrough["passthrough"]

    def test_metrics_of_unrelated_artifacts_do_not_count(self):
        """Without a match the error says how to use an ancestor's metrics."""
        item, other, metric = pad_id("pt"), pad_id("other"), pad_id("met")
        store = _build_forward_walk_store(
            step_map={item: 0, other: 0, metric: 1},
            edges=[(other, metric)],
            metric_values={metric: {"score": 0.9}},
        )

        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0)]
            )
        )
        with pytest.raises(ValueError, match="name the scoring step"):
            op.execute_curator(
                inputs={"passthrough": _df([item])},
                step_number=9,
                artifact_store=store,
            )


class TestCollisionDetection:
    """Tests for field collision detection across steps."""

    @pytest.mark.parametrize("field", ["score", "_score", "_step_names"])
    @pytest.mark.parametrize("chunk_size", [1, 100])
    def test_same_field_two_steps_raises(self, field: str, chunk_size: int) -> None:
        """Same field name from two different steps raises ValueError."""
        first_id = pad_id("pt_a")
        second_id = pad_id("pt_b")
        m1_id = pad_id("m1")
        m2_id = pad_id("m2")

        store = _build_forward_walk_store(
            step_map={first_id: 0, second_id: 0, m1_id: 1, m2_id: 2},
            edges=[(first_id, m1_id), (second_id, m2_id)],
            metric_values={
                m1_id: {field: 0.9},
                m2_id: {field: 0.8},
            },
            step_name_map={0: "generator", 1: "calc_a", 2: "calc_b"},
        )

        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric=field, operator="gt", value=0.5)],
                chunk_size=chunk_size,
            )
        )

        with pytest.raises(ValueError, match="multiple steps") as error:
            op.execute_curator(
                inputs={"passthrough": _df([first_id, second_id])},
                step_number=9,
                artifact_store=store,
            )
        assert f"Field '{field}'" in str(error.value)
        assert 'step 1 ("calc_a")' in str(error.value)
        assert 'step 2 ("calc_b")' in str(error.value)

    def test_only_non_null_metrics_supply_step_membership(self) -> None:
        first_id, second_id = pad_id("pt_a"), pad_id("pt_b")
        first_metric, second_metric = pad_id("m1"), pad_id("m2")
        store = _build_forward_walk_store(
            step_map={first_id: 0, second_id: 0, first_metric: 1, second_metric: 2},
            edges=[(first_id, first_metric), (second_id, second_metric)],
            metric_values={
                first_metric: {"_step_names": 0.9},
                second_metric: {"_step_names": None},
            },
            step_name_map={1: "calc_a", 2: "calc_b"},
        )
        operation = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="_step_names", operator="gt", value=0.5)],
                chunk_size=1,
            )
        )

        result = operation.execute_curator(
            inputs={"passthrough": _df([second_id, first_id, first_id, second_id])},
            step_number=3,
            artifact_store=store,
        )

        assert result.passthrough["passthrough"] == [first_id, first_id]
        criterion = result.metadata["diagnostics"]["criteria"][0]
        assert criterion["resolved_from_step"] == 1
        assert criterion["pass_count"] == 2
        assert criterion["stats"] == {"min": 0.9, "max": 0.9, "mean": 0.9}

    def test_different_fields_no_collision(self):
        """Different field names from different steps -> no collision."""
        pt_id = pad_id("pt")
        m1_id = pad_id("m1")
        m2_id = pad_id("m2")

        store = _build_forward_walk_store(
            step_map={pt_id: 0, m1_id: 1, m2_id: 2},
            edges=[(pt_id, m1_id), (pt_id, m2_id)],
            metric_values={
                m1_id: {"score_a": 0.9},
                m2_id: {"score_b": 0.8},
            },
        )

        op = Filter(
            params=Filter.Params(
                criteria=[
                    Criterion(metric="score_a", operator="gt", value=0.5),
                    Criterion(metric="score_b", operator="gt", value=0.5),
                ]
            )
        )

        result = op.execute_curator(
            inputs={"passthrough": _df([pt_id])},
            step_number=9,
            artifact_store=store,
        )

        assert result.success
        assert pt_id in result.passthrough["passthrough"]


class TestStepDisambiguation:
    """Tests for step/step_number disambiguation on Criterion."""

    def test_step_number_disambiguation(self):
        """step_number on criterion targets specific step's metrics."""
        pt_id = pad_id("pt")
        m1_id = pad_id("m1")
        m2_id = pad_id("m2")

        store = _build_forward_walk_store(
            step_map={pt_id: 0, m1_id: 1, m2_id: 2},
            edges=[(pt_id, m1_id), (pt_id, m2_id)],
            metric_values={
                m1_id: {"score": 0.9},
                m2_id: {"score": 0.3},
            },
            step_name_map={0: "generator", 1: "calc_a", 2: "calc_b"},
        )

        op = Filter(
            params=Filter.Params(
                criteria=[
                    Criterion(metric="score", operator="gt", value=0.5, step_number=1),
                ]
            )
        )

        result = op.execute_curator(
            inputs={"passthrough": _df([pt_id])},
            step_number=9,
            artifact_store=store,
        )

        assert result.success
        assert pt_id in result.passthrough["passthrough"]

    def test_step_name_disambiguation(self):
        """step name on criterion targets specific step's metrics."""
        pt_id = pad_id("pt")
        m1_id = pad_id("m1")
        m2_id = pad_id("m2")

        store = _build_forward_walk_store(
            step_map={pt_id: 0, m1_id: 1, m2_id: 2},
            edges=[(pt_id, m1_id), (pt_id, m2_id)],
            metric_values={
                m1_id: {"score": 0.9},
                m2_id: {"score": 0.3},
            },
            step_name_map={0: "generator", 1: "calc_quality", 2: "calc_ligand"},
        )

        op = Filter(
            params=Filter.Params(
                criteria=[
                    Criterion(
                        metric="score", operator="gt", value=0.5, step="calc_quality"
                    ),
                ]
            )
        )

        result = op.execute_curator(
            inputs={"passthrough": _df([pt_id])},
            step_number=9,
            artifact_store=store,
        )

        assert result.success
        assert pt_id in result.passthrough["passthrough"]
        assert result.metadata["diagnostics"]["criteria"][0]["resolved_from_step"] == 1

    @pytest.mark.parametrize("field", ["_score", "_step_names"])
    def test_two_qualified_criteria_use_their_own_values(self, field: str) -> None:
        pt_id, first_metric, second_metric = map(pad_id, ("pt", "m1", "m2"))
        store = _build_forward_walk_store(
            step_map={pt_id: 0, first_metric: 1, second_metric: 2},
            edges=[(pt_id, first_metric), (pt_id, second_metric)],
            metric_values={
                first_metric: {field: 0.9},
                second_metric: {field: 0.3},
            },
            step_name_map={1: "calc_a", 2: "calc_b"},
        )
        operation = Filter(
            params=Filter.Params(
                criteria=[
                    Criterion(metric=field, operator="gt", value=0.5, step="calc_a"),
                    Criterion(metric=field, operator="lt", value=0.5, step_number=2),
                ]
            )
        )

        result = operation.execute_curator(
            inputs={"passthrough": _df([pt_id])},
            step_number=3,
            artifact_store=store,
        )

        assert result.passthrough["passthrough"] == [pt_id]
        criteria = result.metadata["diagnostics"]["criteria"]
        assert [row["resolved_from_step"] for row in criteria] == [1, 2]
        assert [row["stats"]["mean"] for row in criteria] == [0.9, 0.3]

    def test_step_name_not_found_raises(self):
        """An unknown step raises and lists the steps that exist."""
        pt_id = pad_id("pt")
        m_id = pad_id("met")

        store = _build_forward_walk_store(
            step_map={pt_id: 0, m_id: 1},
            edges=[(pt_id, m_id)],
            metric_values={m_id: {"score": 0.9}},
            step_name_map={0: "generator", 1: "calc"},
        )

        op = Filter(
            params=Filter.Params(
                criteria=[
                    Criterion(
                        metric="score", operator="gt", value=0.5, step="nonexistent"
                    ),
                ]
            )
        )

        with pytest.raises(
            ValueError,
            match=r"matches step='nonexistent'. Steps: step 0 \(\"generator\"\), step 1",
        ):
            op.execute_curator(
                inputs={"passthrough": _df([pt_id])},
                step_number=9,
                artifact_store=store,
            )


class TestFilterPassthroughFailures:
    """Tests for passthrough_failures mode."""

    def test_all_pass_through(self, lineage_store):
        """Mixed pass/fail with passthrough_failures=True -> all in output."""
        ids = lineage_store._ids
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)],
                passthrough_failures=True,
            )
        )

        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a", "pt_b"]}),
            step_number=9,
            artifact_store=lineage_store,
        )

        assert result.success
        passed = result.passthrough["passthrough"]
        assert ids["pt_a"] in passed
        assert ids["pt_b"] in passed
        diag = result.metadata["diagnostics"]
        assert diag["total_passed"] == 1
        assert diag["passthrough_failures"] is True

    def test_no_metrics_raises_with_passthrough_failures(self):
        """Passing failures through does not hide a filter that has no metrics."""
        pt_id = pad_id("pt")
        store = _build_forward_walk_store(
            step_map={pt_id: 0},
            edges=[],
            metric_values={},
        )

        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0)],
                passthrough_failures=True,
            )
        )

        with pytest.raises(ValueError, match="there are no metrics"):
            op.execute_curator(
                inputs=_make_inputs({"passthrough": ["pt"]}),
                step_number=9,
                artifact_store=store,
            )

    def test_default_false_unchanged(self, lineage_store):
        """Default passthrough_failures=False preserves normal filtering."""
        ids = lineage_store._ids
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)],
            )
        )

        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a", "pt_b"]}),
            step_number=9,
            artifact_store=lineage_store,
        )

        passed = result.passthrough["passthrough"]
        assert ids["pt_a"] in passed
        assert ids["pt_b"] not in passed
        assert "passthrough_failures" not in result.metadata["diagnostics"]

    def test_empty_criteria(self, lineage_store):
        """passthrough_failures + no criteria -> flag in diagnostics."""
        op = Filter(params=Filter.Params(criteria=[], passthrough_failures=True))

        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a"]}),
            step_number=9,
            artifact_store=lineage_store,
        )

        assert result.success
        diag = result.metadata["diagnostics"]
        assert diag["passthrough_failures"] is True

    def test_all_pass_naturally(self, lineage_store):
        """All artifacts pass criteria + passthrough_failures -> flag set."""
        ids = lineage_store._ids
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.0)],
                passthrough_failures=True,
            )
        )

        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a", "pt_b"]}),
            step_number=9,
            artifact_store=lineage_store,
        )

        assert result.success
        passed = result.passthrough["passthrough"]
        assert ids["pt_a"] in passed
        assert ids["pt_b"] in passed
        assert result.metadata["diagnostics"]["passthrough_failures"] is True

    def test_logging(self, lineage_store, caplog):
        """Warning logged when failures are passed through."""
        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)],
                passthrough_failures=True,
            )
        )

        with caplog.at_level(
            logging.WARNING, logger="artisan.operations.curator.filter"
        ):
            op.execute_curator(
                inputs=_make_inputs({"passthrough": ["pt_a", "pt_b"]}),
                step_number=9,
                artifact_store=lineage_store,
            )

        assert any("passthrough_failures mode" in msg for msg in caplog.messages)


class TestFilterNestedMetricValues:
    """Tests for flattening nested metric dicts at hydration."""

    def test_filter_execute_nested_metrics(self, lineage_store):
        """Full execute_curator with nested MetricArtifacts."""
        ids = lineage_store._ids

        nested_values = {"scores": {"confidence": 0.85, "similarity": 0.7}}
        nested_df = _make_metrics_df({ids["m_qa"]: nested_values})

        original_side_effect = lineage_store.load_metrics_df.side_effect

        def patched_load(art_ids):
            result = original_side_effect(art_ids)
            if ids["m_qa"] in art_ids:
                result = result.filter(pl.col("artifact_id") != ids["m_qa"])
                override = nested_df.filter(pl.col("artifact_id").is_in(art_ids))
                result = pl.concat([result, override])
            return result

        lineage_store.load_metrics_df.side_effect = patched_load

        op = Filter(
            params=Filter.Params(
                criteria=[
                    Criterion(metric="scores.confidence", operator="gt", value=0.5),
                ]
            )
        )
        result = op.execute_curator(
            inputs=_make_inputs({"passthrough": ["pt_a"]}),
            step_number=9,
            artifact_store=lineage_store,
        )
        assert result.success
        assert ids["pt_a"] in result.passthrough["passthrough"]


def _build_multi_artifact_store(
    n_artifacts: int,
    score_fn,
) -> tuple[Mock, list[str], list[str]]:
    """Build a mock store with n passthrough artifacts and n metrics.

    Each passthrough pt_i has one metric m_i with {"score": score_fn(i)}.

    Returns:
        (store, pt_ids, metric_ids)
    """
    pt_ids = [pad_id(f"pt_{i}") for i in range(n_artifacts)]
    m_ids = [pad_id(f"m_{i}") for i in range(n_artifacts)]

    step_map = {}
    edges = []
    metric_values = {}
    for i in range(n_artifacts):
        step_map[pt_ids[i]] = 0
        step_map[m_ids[i]] = 1
        edges.append((pt_ids[i], m_ids[i]))
        metric_values[m_ids[i]] = {"score": score_fn(i)}

    store = _build_forward_walk_store(step_map, edges, metric_values)
    return store, pt_ids, m_ids


def test_filter_evaluates_each_comparison_once_per_chunk() -> None:
    store, primary_ids, _ = _build_multi_artifact_store(5, lambda index: index)
    operation = Filter(
        params=Filter.Params(
            criteria=[
                Criterion(metric="score", operator="ge", value=1),
                Criterion(metric="score", operator="lt", value=4),
            ],
            chunk_size=2,
        )
    )
    with patch(
        "artisan.operations.curator.filter._criterion_to_expr", wraps=_criterion_to_expr
    ) as comparison:
        result = operation.execute_curator({"passthrough": _df(primary_ids)}, 2, store)
    assert [call.args[0].metric for call in comparison.call_args_list] == [
        "__criterion_0",
        "__criterion_1",
    ] * 3
    assert [len(call.args[0]) for call in store.load_metrics_df.call_args_list] == [
        2,
        2,
        1,
    ]
    assert result.passthrough["passthrough"] == primary_ids[1:4]
    diagnostics = result.metadata["diagnostics"]
    assert [item["pass_count"] for item in diagnostics["criteria"]] == [4, 4]
    assert [stage["count"] for stage in diagnostics["funnel"]] == [5, 4, 3]


class TestFilterChunkedEvaluation:
    """Tests for chunked hydration + evaluation."""

    def test_chunk_size_param_default(self):
        """Default chunk_size is 100_000."""
        op = Filter()
        assert op.params.chunk_size == 100_000

    def test_chunk_size_param_custom(self):
        """Custom chunk_size via Params."""
        op = Filter(params=Filter.Params(chunk_size=50))
        assert op.params.chunk_size == 50

    @pytest.mark.parametrize("chunk_size", [0, -1])
    def test_chunk_size_must_be_positive(self, chunk_size: int) -> None:
        """Zero and negative chunk sizes fail during parameter validation."""
        with pytest.raises(ValueError, match="greater than 0"):
            Filter.Params(chunk_size=chunk_size)

    def test_chunk_boundary_correct_results(self):
        """5 artifacts with chunk_size=2 gives same results as unchunked."""
        scores = [0.1, 0.6, 0.2, 0.8, 0.4]
        store, pt_ids, _m_ids = _build_multi_artifact_store(5, lambda i: scores[i])

        criteria = [Criterion(metric="score", operator="gt", value=0.5)]

        op_chunked = Filter(params=Filter.Params(criteria=criteria, chunk_size=2))
        result_chunked = op_chunked.execute_curator(
            inputs={"passthrough": _df(pt_ids)},
            step_number=9,
            artifact_store=store,
        )

        op_full = Filter(params=Filter.Params(criteria=criteria, chunk_size=100))
        result_full = op_full.execute_curator(
            inputs={"passthrough": _df(pt_ids)},
            step_number=9,
            artifact_store=store,
        )

        assert set(result_chunked.passthrough["passthrough"]) == set(
            result_full.passthrough["passthrough"]
        )
        assert set(result_chunked.passthrough["passthrough"]) == {
            pt_ids[1],
            pt_ids[3],
        }

    def test_chunk_size_1_correct(self):
        """chunk_size=1 processes each artifact individually, same result."""
        scores = [0.9, 0.3, 0.7]
        store, pt_ids, _m_ids = _build_multi_artifact_store(3, lambda i: scores[i])

        criteria = [Criterion(metric="score", operator="ge", value=0.5)]

        op = Filter(params=Filter.Params(criteria=criteria, chunk_size=1))
        result = op.execute_curator(
            inputs={"passthrough": _df(pt_ids)},
            step_number=9,
            artifact_store=store,
        )

        assert set(result.passthrough["passthrough"]) == {pt_ids[0], pt_ids[2]}

    def test_diagnostics_equivalence_chunked_vs_full(self):
        """Diagnostics (pass_count, min, max, mean, funnel) match across chunk sizes."""
        scores = [0.1, 0.6, 0.2, 0.8, 0.4]
        store, pt_ids, _m_ids = _build_multi_artifact_store(5, lambda i: scores[i])

        criteria = [Criterion(metric="score", operator="gt", value=0.3)]

        op_chunked = Filter(params=Filter.Params(criteria=criteria, chunk_size=2))
        result_chunked = op_chunked.execute_curator(
            inputs={"passthrough": _df(pt_ids)},
            step_number=9,
            artifact_store=store,
        )

        op_full = Filter(params=Filter.Params(criteria=criteria, chunk_size=1000))
        result_full = op_full.execute_curator(
            inputs={"passthrough": _df(pt_ids)},
            step_number=9,
            artifact_store=store,
        )

        diag_c = result_chunked.metadata["diagnostics"]
        diag_f = result_full.metadata["diagnostics"]

        assert diag_c["total_input"] == diag_f["total_input"]
        assert diag_c["total_evaluated"] == diag_f["total_evaluated"]
        assert diag_c["total_passed"] == diag_f["total_passed"]

        crit_c = diag_c["criteria"][0]
        crit_f = diag_f["criteria"][0]
        assert crit_c["pass_count"] == crit_f["pass_count"]
        assert crit_c["stats"]["min"] == pytest.approx(crit_f["stats"]["min"])
        assert crit_c["stats"]["max"] == pytest.approx(crit_f["stats"]["max"])
        assert crit_c["stats"]["mean"] == pytest.approx(crit_f["stats"]["mean"])

        assert len(diag_c["funnel"]) == len(diag_f["funnel"])
        for fc, ff in zip(diag_c["funnel"], diag_f["funnel"], strict=True):
            assert fc["count"] == ff["count"]

    def test_single_chunk_degenerate_case(self):
        """chunk_size > total -> behaves exactly like non-chunked."""
        store, pt_ids, _m_ids = _build_multi_artifact_store(
            3, lambda i: [0.9, 0.3, 0.7][i]
        )

        criteria = [Criterion(metric="score", operator="gt", value=0.5)]
        op = Filter(params=Filter.Params(criteria=criteria, chunk_size=999_999))

        result = op.execute_curator(
            inputs={"passthrough": _df(pt_ids)},
            step_number=9,
            artifact_store=store,
        )

        assert set(result.passthrough["passthrough"]) == {pt_ids[0], pt_ids[2]}

    def test_passthrough_failures_with_chunking(self):
        """passthrough_failures=True + chunking -> all IDs pass through."""
        scores = [0.9, 0.3, 0.7]
        store, pt_ids, _m_ids = _build_multi_artifact_store(3, lambda i: scores[i])

        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)],
                passthrough_failures=True,
                chunk_size=2,
            )
        )

        result = op.execute_curator(
            inputs={"passthrough": _df(pt_ids)},
            step_number=9,
            artifact_store=store,
        )

        assert result.success
        assert set(result.passthrough["passthrough"]) == set(pt_ids)
        diag = result.metadata["diagnostics"]
        assert diag["total_passed"] == 2
        assert diag["passthrough_failures"] is True

    def test_chunk_preserves_input_order(self):
        """Passed IDs maintain input order across chunks."""
        scores = [0.9, 0.3, 0.7, 0.8, 0.1]
        store, pt_ids, _m_ids = _build_multi_artifact_store(5, lambda i: scores[i])

        op = Filter(
            params=Filter.Params(
                criteria=[Criterion(metric="score", operator="gt", value=0.5)],
                chunk_size=2,
            )
        )

        result = op.execute_curator(
            inputs={"passthrough": _df(pt_ids)},
            step_number=9,
            artifact_store=store,
        )

        passed = result.passthrough["passthrough"]
        assert passed == [pt_ids[0], pt_ids[2], pt_ids[3]]


@pytest.mark.parametrize("chunk_size", [1, 2, 100])
@pytest.mark.parametrize("by_name", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
def test_qualified_criteria_keep_distinct_values_and_duplicate_order(
    chunk_size: int, by_name: bool, reverse: bool
) -> None:
    primary = [pad_id(f"qualified_{i}") for i in range(3)]
    first = [pad_id(f"first_{i}") for i in range(3)]
    second = [pad_id(f"second_{i}") for i in range(3)]
    values = {
        **{
            mid: {"score": score}
            for mid, score in zip(first, [0.9, 0.8, 0.1], strict=True)
        },
        **{
            mid: {"score": score}
            for mid, score in zip(second, [0.2, 0.3, 0.7], strict=True)
        },
    }
    if reverse:
        values = dict(reversed(values.items()))
    store = _build_forward_walk_store(
        dict.fromkeys(primary, 0) | dict.fromkeys(first, 1) | dict.fromkeys(second, 2),
        list(zip(primary, first, strict=True))
        + list(zip(primary, second, strict=True)),
        values,
        step_name_map={1: "first", 2: "second"},
    )
    criteria = [
        {"metric": "score", "operator": "gt", "value": 0.5},
        {"metric": "score", "operator": "lt", "value": 0.5},
    ]
    for index, criterion in enumerate(criteria, 1):
        criterion.update(
            {"step": "first" if index == 1 else "second"}
            if by_name
            else {"step_number": index}
        )
    expected_stats = [(1, 0.65), (2, 0.375)]
    if reverse:
        criteria.reverse()
        expected_stats.reverse()
    op = Filter(params={"criteria": criteria, "chunk_size": chunk_size})
    input_ids = [primary[1], primary[0], primary[1], primary[2]]
    result = op.execute_curator({"passthrough": _df(input_ids)}, 3, store)

    assert result.passthrough["passthrough"] == input_ids[:3]
    diagnostics = result.metadata["diagnostics"]
    assert [row["count"] for row in diagnostics["funnel"]] == [4, 3, 3]
    for row, (step, mean) in zip(diagnostics["criteria"], expected_stats, strict=True):
        assert row["metric"] == "score"
        assert row["resolved_from_step"] == step
        assert row["pass_count"] == 3
        assert row["stats"]["mean"] == pytest.approx(mean)


@pytest.mark.parametrize("chunk_size", [1, 2, 100])
@pytest.mark.parametrize(("operator", "expected"), [("eq", [0]), ("ne", [1])])
def test_string_criteria_have_counts_without_numeric_statistics(
    chunk_size: int, operator: str, expected: list[int]
) -> None:
    primary = [pad_id(f"string_{i}") for i in range(3)]
    metrics = [pad_id(f"category_{i}") for i in range(3)]
    store = _build_forward_walk_store(
        dict.fromkeys(primary, 0) | dict.fromkeys(metrics, 1),
        list(zip(primary, metrics, strict=True)),
        {
            mid: {"category": value}
            for mid, value in zip(metrics, ["pass", "fail", None], strict=True)
        },
    )
    op = Filter(
        params={
            "criteria": [{"metric": "category", "operator": operator, "value": "pass"}],
            "chunk_size": chunk_size,
        }
    )
    result = op.execute_curator({"passthrough": _df(primary)}, 2, store)
    assert result.passthrough["passthrough"] == [primary[i] for i in expected]
    assert result.metadata["diagnostics"]["criteria"][0]["stats"] == {}
    assert result.metadata["diagnostics"]["criteria"][0]["pass_count"] == 1


@pytest.mark.parametrize("chunk_size", [1, 100])
def test_unqualified_collision_is_detected_across_chunks(chunk_size: int) -> None:
    primary = [pad_id("collision_a"), pad_id("collision_b")]
    metrics = [pad_id("collision_m1"), pad_id("collision_m2")]
    store = _build_forward_walk_store(
        dict.fromkeys(primary, 0) | {metrics[0]: 1, metrics[1]: 2},
        list(zip(primary, metrics, strict=True)),
        {metrics[0]: {"score": 0.9}, metrics[1]: {"score": 0.8}},
        step_name_map={1: "first_metrics", 2: "second_metrics"},
    )
    op = Filter(
        params={
            "criteria": [{"metric": "score", "operator": "gt", "value": 0.5}],
            "chunk_size": chunk_size,
        }
    )
    with pytest.raises(ValueError, match="multiple steps") as caught:
        op.execute_curator({"passthrough": _df(primary)}, 3, store)
    assert 'step 1 ("first_metrics")' in str(caught.value)
    assert 'step 2 ("second_metrics")' in str(caught.value)


@pytest.mark.parametrize(
    ("selector", "message"),
    [
        ({"step": "calc", "step_number": 1}, None),
        ({"step": "wrong", "step_number": 1}, "step='wrong', step_number=1"),
        ({"step": "missing"}, "step='missing'"),
        ({"step_number": 99}, "step_number=99"),
        ({"step": "later"}, "step='later'"),
    ],
)
def test_selected_step_must_exist_before_the_filter(
    selector: dict, message: str | None
) -> None:
    primary, metric = pad_id("selected_primary"), pad_id("selected_metric")
    store = _build_forward_walk_store(
        {primary: 0, metric: 1},
        [(primary, metric)],
        {metric: {"score": 0.9}},
        step_name_map={0: "gen", 1: "calc", 2: "filter", 3: "later"},
    )
    op = Filter(
        params={
            "criteria": [
                {"metric": "score", "operator": "gt", "value": 0.5, **selector}
            ]
        }
    )
    if message is None:
        result = op.execute_curator({"passthrough": _df([primary])}, 2, store)
        assert result.passthrough["passthrough"] == [primary]
        return
    with pytest.raises(ValueError, match="No step before this filter") as error:
        op.execute_curator({"passthrough": _df([primary])}, 2, store)
    assert message in str(error.value)
    assert 'Steps: step 0 ("gen"), step 1 ("calc").' in str(error.value)


def test_ambiguous_step_name_requires_number() -> None:
    primary, metric = pad_id("ambiguous_primary"), pad_id("ambiguous_metric")
    store = _build_forward_walk_store(
        {primary: 0, metric: 1},
        [(primary, metric)],
        {metric: {"score": 0.9}},
        step_name_map={1: "calc", 2: "calc"},
    )
    op = Filter(
        params={
            "criteria": [
                {"metric": "score", "operator": "gt", "value": 0.5, "step": "calc"}
            ]
        }
    )
    with pytest.raises(ValueError, match="matches multiple step numbers"):
        op.execute_curator({"passthrough": _df([primary])}, 3, store)


def test_qualified_discovery_does_not_pollute_default_values() -> None:
    primary = [pad_id("default_a"), pad_id("default_b")]
    first, second = pad_id("default_metric"), pad_id("target_metric")
    store = _build_forward_walk_store(
        dict.fromkeys(primary, 0) | {first: 1, second: 2},
        [(primary[0], first), (primary[0], second), (primary[1], first)],
        {first: {"score": 0.9, "quality": 0.8}, second: {"score": 0.2}},
    )
    op = Filter(
        params={
            "criteria": [
                {"metric": "quality", "operator": "gt", "value": 0.5},
                {"metric": "score", "operator": "lt", "value": 0.5, "step_number": 2},
            ]
        }
    )
    result = op.execute_curator({"passthrough": _df(primary)}, 3, store)
    assert result.passthrough["passthrough"] == [primary[0]]
    assert [
        row["pass_count"] for row in result.metadata["diagnostics"]["criteria"]
    ] == [2, 1]


@pytest.mark.parametrize(
    ("values", "threshold", "mean"),
    [
        ([True, False, None], True, 0.5),
        (["1", "3", None], "3", 2.0),
    ],
)
def test_numeric_statistics_keep_scalar_conversion(values, threshold, mean) -> None:
    primary = [pad_id(f"numeric_{i}") for i in range(3)]
    metrics = [pad_id(f"numeric_metric_{i}") for i in range(3)]
    store = _build_forward_walk_store(
        dict.fromkeys(primary, 0) | dict.fromkeys(metrics, 1),
        list(zip(primary, metrics, strict=True)),
        {
            mid: {"__criterion_0": value}
            for mid, value in zip(metrics, values, strict=True)
        },
    )
    op = Filter(
        params={
            "criteria": [
                {"metric": "__criterion_0", "operator": "eq", "value": threshold}
            ],
            "chunk_size": 2,
        }
    )
    result = op.execute_curator({"passthrough": _df(primary)}, 2, store)
    diagnostic = result.metadata["diagnostics"]["criteria"][0]
    assert diagnostic["pass_count"] == 1
    assert diagnostic["metric"] == "__criterion_0"
    assert diagnostic["stats"]["mean"] == mean


def _filter(store: Mock, inputs: dict[str, list[str]], *criteria: dict, **params):
    defaults = {"metric": "score", "operator": "gt", "value": 0.5}
    operation = Filter(
        params={
            "criteria": [defaults | criterion for criterion in criteria or ({},)],
            **params,
        }
    )
    store.given = inputs
    return operation.execute_curator(
        {role: _df(ids) for role, ids in inputs.items()}, 9, store
    )


def _add_links(store: Mock, execution: str, links: list[tuple[str, str]]) -> None:
    """Record more parent links under one execution."""
    store.links.extend((execution, *link) for link in links)


def _selected(store: Mock, inputs: dict[str, list[str]], *criteria: dict) -> list[str]:
    return _filter(store, inputs, *criteria).passthrough["passthrough"]


class TestMetricMatching:
    """Tests for which metrics belong to which artifacts."""

    def test_artifacts_sharing_a_metric_all_match(self) -> None:
        """Equal scores share one metric artifact, also under a step selector."""
        first, second, metric = map(pad_id, ("a", "b", "m"))
        store = _build_forward_walk_store(
            {first: 0, second: 0, metric: 1},
            [(first, metric), (second, metric)],
            {metric: {"score": 0.9}},
        )
        for selector in ({}, {"step_number": 1}, {"step": "step_1"}):
            assert _selected(store, {"passthrough": [first, second]}, selector) == [
                first,
                second,
            ]

    def test_metric_belongs_to_its_nearest_artifact(self) -> None:
        """A child's metric does not also score a parent in the same input."""
        parent, child, own, inherited = map(pad_id, ("p", "c", "mp", "mc"))
        store = _build_forward_walk_store(
            {parent: 0, child: 1, own: 2, inherited: 2},
            [(parent, child), (parent, own), (child, inherited)],
            {own: {"score": 0.9}, inherited: {"score": 0.1}},
        )
        assert _selected(store, {"passthrough": [parent, child]}) == [parent]

    @pytest.mark.parametrize("given", [False, True])
    def test_measured_parent_scores_its_children(self, given: bool) -> None:
        """A named step or metrics input may score an ancestor of the artifacts."""
        good, bad = pad_id("good"), pad_id("bad")
        children = [pad_id(f"child_{i}") for i in range(4)]
        scores = [pad_id("m_good"), pad_id("m_bad")]
        measured = [(good, scores[0]), (bad, scores[1])]
        store = _build_forward_walk_store(
            {good: 0, bad: 0} | dict.fromkeys(children, 1) | dict.fromkeys(scores, 2),
            [
                *((good, child) for child in children[:2]),
                *((bad, child) for child in children[2:]),
                *measured,
            ],
            {scores[0]: {"score": 0.9}, scores[1]: {"score": 0.1}},
            input_edges=measured,
        )
        inputs = {"passthrough": children} | ({"metrics": scores} if given else {})
        criterion = {} if given else {"step_number": 2}
        result = _filter(store, inputs, criterion)
        assert result.passthrough["passthrough"] == children[:2]
        (row,) = result.metadata["diagnostics"]["criteria"]
        assert row["uses_ancestor_metrics"]
        if not given:
            with pytest.raises(ValueError, match="pass its output as the 'metrics'"):
                _selected(store, inputs)

    def test_nearest_measured_ancestor_wins(self) -> None:
        """A score on the parent hides a score on the grandparent."""
        top, middle, item, far, near = map(pad_id, ("t", "mid", "i", "far", "near"))
        store = _build_forward_walk_store(
            {top: 0, middle: 1, item: 2, far: 3, near: 3},
            [(top, middle), (middle, item), (top, far), (middle, near)],
            {far: {"score": 0.1}, near: {"score": 0.9}},
        )
        assert _selected(store, {"passthrough": [item]}, {"step_number": 3}) == [item]

    def test_sibling_metric_is_not_taken_from_a_shared_parent(self) -> None:
        """A sibling's score says nothing about an artifact that has none."""
        parent, item, sibling, metric = map(pad_id, ("p", "i", "s", "m"))
        store = _build_forward_walk_store(
            {parent: 0, item: 1, sibling: 1, metric: 2},
            [(parent, item), (parent, sibling), (sibling, metric)],
            {metric: {"score": 0.9}},
        )
        with pytest.raises(ValueError, match="or to an ancestor of one"):
            _selected(store, {"passthrough": [item]}, {"step_number": 2})

    def test_metric_passed_along_counts_from_its_first_step(self) -> None:
        """Merged metrics are not a second scorer."""
        item, metric = pad_id("i"), pad_id("m")
        store = _build_forward_walk_store(
            {item: 0, metric: 1},
            [(item, metric)],
            {metric: {"score": 0.9}},
            passed_along=[(2, metric)],
        )
        result = _filter(store, {"passthrough": [item]})
        assert result.passthrough["passthrough"] == [item]
        diagnostics = result.metadata["diagnostics"]
        assert diagnostics["criteria"][0]["resolved_from_step"] == 1
        assert diagnostics["metric_sources"] == [
            {"step_number": 1, "step_name": "step_1", "metric_count": 1}
        ]

    @pytest.mark.parametrize("selector", [{}, {"step_number": 1}])
    @pytest.mark.parametrize("scored", [False, True])
    def test_equal_metric_from_another_run_is_ignored(
        self, selector: dict, scored: bool
    ) -> None:
        """Another run linked the same metric content to a different artifact."""
        first, second, shared, own = map(pad_id, ("a", "b", "shared", "own"))
        store = _build_forward_walk_store(
            {first: 0, second: 0, shared: 1} | ({own: 1} if scored else {}),
            [(second, shared)] + ([(first, own)] if scored else []),
            {shared: {"score": 0.9}, own: {"score": 0.1}},
            other_run_edges=[(first, shared)],
        )
        assert _selected(store, {"passthrough": [first, second]}, selector) == [second]

    def test_equal_metric_from_another_step_is_ignored(self) -> None:
        """A named step scores only the artifacts that it scored itself."""
        first, second, shared, other = map(pad_id, ("a", "b", "shared", "other"))
        store = _build_forward_walk_store(
            {first: 0, second: 0, shared: 1, other: 2},
            [(first, shared), (second, other)],
            {shared: {"score": 0.9}, other: {"score": 0.1}},
        )
        _add_links(store, "step-2", [(second, shared)])
        items = {"passthrough": [first, second]}
        assert _selected(store, items, {"step_number": 1}) == [first]


class TestMetricsInput:
    """Tests for the optional ``metrics`` input role."""

    @pytest.fixture
    def rescored(self) -> tuple[Mock, str, str, str]:
        """One artifact scored high by its own run and low by an earlier one."""
        item, own, earlier = map(pad_id, ("i", "own", "earlier"))
        store = _build_forward_walk_store(
            {item: 0, own: 1},
            [(item, own)],
            {own: {"score": 0.9}, earlier: {"score": 0.1}},
            input_edges=[(item, earlier)],
        )
        return store, item, own, earlier

    def test_only_given_metrics_are_used(self, rescored) -> None:
        store, item, _own, earlier = rescored
        assert _selected(store, {"passthrough": [item]}) == [item]
        result = _filter(store, {"passthrough": [item], "metrics": [earlier]})
        assert result.passthrough["passthrough"] == []
        diagnostics = result.metadata["diagnostics"]
        assert diagnostics["criteria"][0]["resolved_from_step"] is None
        assert diagnostics["metric_sources"] == [
            {"step_number": None, "step_name": None, "metric_count": 1}
        ]

    @pytest.mark.parametrize("selector", [{"step": "step_1"}, {"step_number": 1}])
    def test_step_selector_is_rejected(self, rescored, selector: dict) -> None:
        store, item, _own, earlier = rescored
        inputs = {"passthrough": [item], "metrics": [earlier]}
        with pytest.raises(ValueError, match="'quality' names a step"):
            _filter(store, inputs, {}, {"metric": "quality", **selector})

    def test_empty_input_does_not_fall_back_to_the_run(self, rescored) -> None:
        store, item, _own, _earlier = rescored
        with pytest.raises(ValueError, match="no metrics in the 'metrics' input"):
            _filter(store, {"passthrough": [item], "metrics": []})

    @pytest.mark.parametrize("items", [("a",), ("a", "b")])
    @pytest.mark.parametrize("in_this_run", [False, True])
    def test_bare_metric_ids_shared_by_runs_raise(
        self, items: tuple[str, ...], in_this_run: bool
    ) -> None:
        """Without a producer, equal content may stand for either run's scores."""
        first, second, shared = map(pad_id, ("a", "b", "shared"))
        links = [(first, shared), (second, shared)]
        store = _build_forward_walk_store(
            {first: 0, second: 0} | ({shared: 1} if in_this_run else {}),
            links[:1] if in_this_run else [],
            {shared: {"score": 0.9}},
            other_run_edges=links[1:],
        )
        if not in_this_run:
            _add_links(store, "another-run", links[:1])
        inputs = {"passthrough": [pad_id(item) for item in items], "metrics": [shared]}
        with pytest.raises(ValueError, match="from different artifacts") as error:
            _filter(store, inputs)
        assert shared in str(error.value)

    def test_bare_metric_ids_with_one_reading_are_used(self) -> None:
        first, second, shared, other = map(pad_id, ("a", "b", "shared", "other"))
        store = _build_forward_walk_store(
            {first: 0, second: 0, shared: 1},
            [(first, shared), (second, shared)],
            {shared: {"score": 0.9}, other: {"score": 0.9}},
            other_run_edges=[(first, other)],
        )
        _add_links(store, "same-reading", [(first, other)])
        items = [first, second]
        for metric, expected in ((shared, items), (other, [first])):
            inputs = {"passthrough": items, "metrics": [metric]}
            assert _selected(store, inputs) == expected

    def test_given_metric_keeps_the_links_of_its_producer(self) -> None:
        """This run wrote the same metric content for another artifact."""
        first, second, shared, other = map(pad_id, ("a", "b", "shared", "other"))
        store = _build_forward_walk_store(
            {first: 0, second: 0, shared: 1},
            [(second, shared)],
            {shared: {"score": 0.9}, other: {"score": 0.1}},
            input_edges=[(first, shared), (second, other)],
        )
        inputs = {"passthrough": [first, second], "metrics": [shared, other]}
        assert _selected(store, inputs) == [first]

    def test_given_metrics_may_come_from_several_steps_of_this_run(self) -> None:
        first, second, one, two = map(pad_id, ("a", "b", "one", "two"))
        store = _build_forward_walk_store(
            {first: 0, second: 0, one: 1, two: 2},
            [(first, one), (second, two)],
            {one: {"score": 0.9}, two: {"score": 0.8}},
            input_edges=[(first, one), (second, two)],
        )
        items = [first, second]
        assert _selected(store, {"passthrough": items, "metrics": [one, two]}) == items
        with pytest.raises(ValueError, match="metrics from multiple steps"):
            _selected(store, {"passthrough": items})


class TestFieldValues:
    """Tests for reading fields from each metric separately."""

    @staticmethod
    def _store(values: list[dict]) -> tuple[Mock, list[str]]:
        items = [pad_id(f"item_{i}_") for i in range(len(values))]
        metrics = [pad_id(f"metric_{i}_") for i in range(len(values))]
        store = _build_forward_walk_store(
            dict.fromkeys(items, 0) | dict.fromkeys(metrics, 1),
            list(zip(items, metrics, strict=True)),
            dict(zip(metrics, values, strict=True)),
        )
        return store, items

    def test_decimal_after_many_whole_numbers_is_not_cut(self) -> None:
        store, items = self._store([{"score": 2}] * 100 + [{"score": 2.5}])
        assert _selected(store, {"passthrough": items}, {"value": 2}) == items[-1:]

    def test_field_first_seen_after_many_metrics_is_read(self) -> None:
        store, items = self._store([{"other": 1}] * 100 + [{"score": 0.9}])
        assert _selected(store, {"passthrough": items}) == items[-1:]

    @pytest.mark.parametrize("operator", ["gt", "ge", "lt", "le", "eq", "ne"])
    def test_nan_is_missing(self, operator: str) -> None:
        """NaN fails every comparison without affecting other artifacts."""
        store, items = self._store([{"score": float("nan")}, {"score": 0.9}])
        expected = [] if operator in {"lt", "le", "eq"} else items[1:]
        result = _filter(store, {"passthrough": items}, {"operator": operator})
        assert result.passthrough["passthrough"] == expected
        assert result.metadata["diagnostics"]["criteria"][0]["stats"] == {
            "min": 0.9,
            "max": 0.9,
            "mean": 0.9,
        }

    def test_infinity_compares_but_leaves_statistics_finite(self) -> None:
        store, items = self._store([{"score": float("inf")}, {"score": 0.9}])
        result = _filter(store, {"passthrough": items}, {"value": 1})
        assert result.passthrough["passthrough"] == items[:1]
        stats = result.metadata["diagnostics"]["criteria"][0]["stats"]
        assert stats == {"min": 0.9, "max": 0.9, "mean": 0.9}

    def test_unnamed_fields_may_disagree_on_type(self) -> None:
        store, items = self._store(
            [{"score": 0.9, "note": 1}, {"score": 0.1, "note": {"a": ["x"]}}]
        )
        assert _selected(store, {"passthrough": items}) == items[:1]

    def test_named_field_must_hold_one_kind_of_value(self) -> None:
        store, items = self._store([{"score": 0.9}, {"score": "high"}])
        with pytest.raises(ValueError, match="'score' has values that cannot be"):
            _selected(store, {"passthrough": items})

    def test_dotted_key_and_nested_field_are_both_read(self) -> None:
        store, items = self._store([{"site.sasa": 0.9}, {"site": {"sasa": 0.8}}])
        assert _selected(store, {"passthrough": items}, {"metric": "site.sasa"}) == (
            items
        )

    @pytest.mark.parametrize("chunk_size", [1, 100])
    def test_value_missing_for_some_fails_only_those(self, chunk_size: int) -> None:
        store, items = self._store([{"other": 1}, {"score": 0.9}, {"score": None}])
        result = _filter(store, {"passthrough": items}, chunk_size=chunk_size)
        assert result.passthrough["passthrough"] == items[1:2]

    def test_field_missing_for_all_items_raises_only_if_no_metric_has_it(self) -> None:
        """An earlier filter may have removed every artifact with the field."""
        store, items = self._store([{"score": 0.9}, {"rmsd": 0.9}])
        assert _selected(store, {"passthrough": items[:1]}, {"metric": "rmsd"}) == []
        with pytest.raises(ValueError, match=r"'rsmd'\. Fields: rmsd, score\."):
            _selected(store, {"passthrough": items[:1]}, {"metric": "rsmd"})

    def test_field_null_everywhere_selects_nothing(self) -> None:
        store, items = self._store([{"score": None}, {"score": None}])
        assert _selected(store, {"passthrough": items}) == []


class TestConflictingValues:
    """Tests for one artifact with several metrics that share a field."""

    @staticmethod
    def _store(values: list[float | None]) -> tuple[Mock, str, list[str]]:
        item = pad_id("item")
        metrics = [pad_id(f"metric_{i}") for i in range(len(values))]
        store = _build_forward_walk_store(
            {item: 0} | dict.fromkeys(metrics, 1),
            [(item, metric) for metric in metrics],
            {
                metric: {"score": value}
                for metric, value in zip(metrics, values, strict=True)
            },
        )
        return store, item, metrics

    @pytest.mark.parametrize("selector", [{}, {"step_number": 1}])
    def test_different_values_raise(self, selector: dict) -> None:
        store, item, metrics = self._store([0.9, 0.2])
        with pytest.raises(ValueError, match="different values of 'score'") as error:
            _selected(store, {"passthrough": [item]}, selector)
        message = str(error.value)
        assert item in message
        for metric, value in zip(metrics, (0.9, 0.2), strict=True):
            assert f'{value} in metric {metric} from step 1 ("step_1")' in message

    @pytest.mark.parametrize("values", [[0.9, 0.9], [None, 0.9], [0.9, None]])
    def test_agreeing_or_missing_values_do_not_conflict(self, values: list) -> None:
        store, item, _metrics = self._store(values)
        assert _selected(store, {"passthrough": [item]}) == [item]
