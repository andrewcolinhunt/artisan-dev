"""Curator operation that filters artifacts by structured metric criteria.

Matches metrics to artifacts by lineage, evaluates AND'd criteria, and returns
the IDs of passthrough artifacts that pass all criteria.
"""

from __future__ import annotations

import json
import logging
import math
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum, auto
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

import polars as pl
from pydantic import BaseModel, Field

from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.execution.curator_result import PassthroughResult
from artisan.schemas.specs.input_spec import InputSpec
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.utils.dicts import flatten_dict

if TYPE_CHECKING:
    from artisan.storage.core.artifact_store import ArtifactStore
    from artisan.storage.core.provenance_store import ProvenanceStore

logger = logging.getLogger(__name__)


class Criterion(BaseModel):
    """Compare a metric field, optionally from a selected pipeline step.

    Attributes:
        metric: Metric field name, using dots for nested fields.
        operator: Comparison applied to each selected value.
        value: Numeric, string, or Boolean comparison value.
        step: Name of a step in the run that owns the filter; ambiguous names
            also require ``step_number``.
        step_number: Number of a step in the run that owns the filter.
    """

    metric: str
    operator: Literal["gt", "ge", "lt", "le", "eq", "ne"]
    value: float | int | str | bool
    step: str | None = None
    step_number: int | None = None


class Filter(OperationDefinition):
    """Filter artifacts by evaluating structured criteria against matched metrics.

    Metrics come from the steps that the filter's own run accepted before it,
    or only from the optional ``metrics`` input, which takes outputs of any run
    in the store. A metric belongs to its nearest ancestors among the
    passthrough artifacts. When a criterion names a step, or ``metrics`` is
    given, and none of those metrics descends from a passthrough artifact, each
    artifact takes the metrics of its nearest measured ancestor instead.

    The step fails rather than choosing between different values for one
    artifact, or when a criterion names an unknown field or step.
    """

    name = "filter"
    version: ClassVar[str] = "3"
    description = (
        "Filter artifacts by evaluating structured criteria against matched metrics"
    )

    class InputRole(StrEnum):
        passthrough = auto()
        metrics = auto()

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.passthrough: InputSpec(
            artifact_type=ArtifactTypes.ANY,
            required=True,
            description="Artifacts to filter (any type)",
        ),
        InputRole.metrics: InputSpec(
            artifact_type=ArtifactTypes.METRIC,
            required=False,
            description="Metrics to use, from any run, instead of this run's own",
        ),
    }

    class OutputRole(StrEnum):
        passthrough = auto()

    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.passthrough: OutputSpec(
            artifact_type=ArtifactTypes.ANY,
            required=False,
            description="Artifacts that passed all filter criteria",
        )
    }

    hydrate_inputs: ClassVar[bool] = False
    independent_input_streams: ClassVar[bool] = True

    class Params(BaseModel):
        """Filter operation parameters.

        Attributes:
            criteria (list[Criterion]): AND'd filter criteria to evaluate.
            passthrough_failures (bool): If True, pass all artifacts
                through regardless of criteria (diagnostics still computed).
            chunk_size (int): Number of passthrough artifacts per
                hydration/evaluation chunk.
        """

        criteria: list[Criterion] = []
        passthrough_failures: bool = False
        chunk_size: int = Field(default=100_000, gt=0)

    params: Params = Params()

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> PassthroughResult:
        """Evaluate filter criteria and return passing artifact IDs.

        Args:
            inputs: Role names to DataFrames with ``artifact_id``.
            step_number: Current filter step number; only steps before it
                supply metrics.
            artifact_store: Store for lineage matching and metric hydration.

        Returns:
            PassthroughResult with artifact IDs that passed all criteria.

        Raises:
            ValueError: If ``passthrough`` role is missing, a criterion names a
                step together with the ``metrics`` input or a step that does
                not exist, no matched metric has a criterion's field, or the
                matched metrics leave more than one value to choose from.
        """
        if "passthrough" not in inputs:
            msg = f"Filter requires a 'passthrough' input role. Got: {list(inputs.keys())}"
            raise ValueError(msg)

        passthrough_df = inputs["passthrough"]

        if passthrough_df.is_empty():
            return PassthroughResult(success=True, passthrough={"passthrough": []})

        if not self.params.criteria:
            passthrough_ids = passthrough_df["artifact_id"].to_list()
            diag = _assemble_diagnostics(
                total_input=len(passthrough_ids),
                total_evaluated=len(passthrough_ids),
                total_metrics_discovered=0,
                total_passed=len(passthrough_ids),
                metric_sources=[],
                criteria=[],
                funnel=_build_funnel([], [len(passthrough_ids)]),
            )
            if self.params.passthrough_failures:
                diag["passthrough_failures"] = True
            return PassthroughResult(
                success=True,
                passthrough={"passthrough": passthrough_ids},
                metadata={"diagnostics": diag},
            )

        matcher = _MetricMatcher(
            passthrough_df,
            inputs.get("metrics"),
            step_number,
            artifact_store.provenance,
        )
        selections = matcher.select(self.params.criteria)
        metric_ids = {
            metric_id
            for selection in selections.values()
            for metric_id in selection.pairs["metric_id"].to_list()
        }
        accumulator = _DiagnosticsAccumulator(self.params.criteria)
        passed_ids: list[str] = []

        for chunk_start in range(0, passthrough_df.height, self.params.chunk_size):
            chunk = passthrough_df.slice(chunk_start, self.params.chunk_size)
            wide, bound = _build_criterion_frame(
                chunk, self.params.criteria, selections, artifact_store, matcher.steps
            )
            evaluation = _evaluate_chunk(wide, bound)
            accumulator.update(wide, bound, evaluation)
            if not self.params.passthrough_failures:
                passed_ids.extend(evaluation.passed_ids)

        for criterion in self.params.criteria:
            selection = selections[criterion.step, criterion.step_number]
            if criterion.metric not in selection.fields:
                raise ValueError(
                    _missing_field_message(criterion.metric, selection, artifact_store)
                )

        total_passed = accumulator.total_passed
        diagnostics = accumulator.finalize(
            criteria=self.params.criteria,
            resolved_steps=[
                selections[item.step, item.step_number].source_step(item.metric)
                for item in self.params.criteria
            ],
            metric_sources=_build_metric_sources(metric_ids, matcher.steps),
            total_input=passthrough_df.height,
            total_passed=total_passed,
            total_metrics_discovered=len(metric_ids),
        )

        if self.params.passthrough_failures:
            diagnostics["passthrough_failures"] = True
            n_failed = accumulator.total_evaluated - total_passed
            n_non_evaluable = passthrough_df.height - accumulator.total_evaluated
            if n_failed or n_non_evaluable:
                logger.warning(
                    "Filter (passthrough_failures mode): %d/%d failed criteria, "
                    "%d non-evaluable — all %d artifacts passed through",
                    n_failed,
                    accumulator.total_evaluated,
                    n_non_evaluable,
                    passthrough_df.height,
                )

        return PassthroughResult(
            success=True,
            passthrough={
                "passthrough": (
                    passthrough_df["artifact_id"].to_list()
                    if self.params.passthrough_failures
                    else passed_ids
                )
            },
            metadata={"diagnostics": diagnostics},
        )


def _criterion_to_expr(c: Criterion) -> pl.Expr:
    """Convert a Criterion to a Polars boolean expression.

    Args:
        c: Criterion with metric (column name), operator, and value.

    Returns:
        Polars expression that evaluates to True when the criterion is met.
    """
    col = pl.col(c.metric)
    match c.operator:
        case "gt":
            return col > c.value
        case "ge":
            return col >= c.value
        case "lt":
            return col < c.value
        case "le":
            return col <= c.value
        case "eq":
            return col == c.value
        case "ne":
            return col != c.value


type _Selector = tuple[str | None, int | None]


@dataclass(frozen=True)
class _RunSteps:
    """Name the run's steps before the filter and the step each metric came from.

    A metric that later steps passed along counts as coming from the first.
    """

    names: dict[int, str]
    first_steps: dict[str, int]

    def label(self, step_number: int) -> str:
        return f'step {step_number} ("{self.names.get(step_number, "unknown")}")'

    def resolve(self, step: str | None, step_number: int | None) -> int:
        """Return the one step that a selector names."""
        matching = [
            number
            for number, name in sorted(self.names.items())
            if (step is None or name == step)
            and (step_number is None or number == step_number)
        ]
        if len(matching) == 1:
            return matching[0]
        if matching:
            msg = (
                f"Step name '{step}' matches multiple step numbers: "
                f"{matching}. Use step_number to disambiguate."
            )
            raise ValueError(msg)
        selector = ", ".join(
            f"{name}={value!r}"
            for name, value in (("step", step), ("step_number", step_number))
            if value is not None
        )
        known = ", ".join(self.label(number) for number in sorted(self.names))
        msg = (
            f"No step before this filter in its run matches {selector}. "
            f"Steps: {known or 'none'}."
        )
        raise ValueError(msg)


@dataclass
class _MetricSelection:
    """One selector's metrics, their matches, and what reading them has shown."""

    description: str
    metric_ids: list[str]
    pairs: pl.DataFrame
    step_number: int | None
    uses_ancestors: bool
    fields: set[str] = field(default_factory=set)
    observed_steps: dict[str, set[int]] = field(default_factory=dict)

    def source_step(self, metric_field: str) -> int | None:
        """Return the step that supplied a field, when it is known to be one."""
        if self.step_number is not None:
            return self.step_number
        steps = self.observed_steps.get(metric_field, set())
        return next(iter(steps)) if len(steps) == 1 else None


class _MetricMatcher:
    """Match metrics to items through the lineage that the filter's run accepted."""

    def __init__(
        self,
        items: pl.DataFrame,
        given_metrics: pl.DataFrame | None,
        step_number: int,
        provenance: ProvenanceStore,
    ) -> None:
        before = pl.col("step_number") < step_number
        self._items = items.select("artifact_id").unique()
        self._given = given_metrics
        self._metrics = provenance.load_accepted_membership_df(
            artifact_type="metric"
        ).filter(before)
        self._executions = provenance.load_accepted_executions_df()
        self._links = provenance.load_execution_edges_df().filter(
            pl.col("source_artifact_id") != pl.col("target_artifact_id")
        )
        self._run_links = _prefer_executions(
            self._links,
            self._executions.filter(before | (pl.col("input_role") == "passthrough")),
        )
        self.steps = _RunSteps(
            names={
                number: name
                for number, name in provenance.load_step_name_map().items()
                if number < step_number
            },
            first_steps=dict(
                self._metrics.group_by("artifact_id")
                .agg(pl.col("step_number").min())
                .iter_rows()
            ),
        )

    def select(self, criteria: list[Criterion]) -> dict[_Selector, _MetricSelection]:
        """Match each distinct selector separately, keeping their metrics apart."""
        if self._given is not None:
            named = next((c for c in criteria if (c.step, c.step_number) != _ANY), None)
            if named is not None:
                msg = (
                    f"The criterion on '{named.metric}' names a step, but the "
                    "'metrics' input already decides which metrics are used. "
                    "Remove the step from the criterion, or the 'metrics' input."
                )
                raise ValueError(msg)
            return {_ANY: self._select_given(self._given)}
        return {
            selector: self._select_from_run(selector)
            for selector in dict.fromkeys((c.step, c.step_number) for c in criteria)
        }

    def _select_given(self, metrics: pl.DataFrame) -> _MetricSelection:
        producing = self._executions.filter(pl.col("input_role") == "metrics")
        return self._match(
            "the 'metrics' input", metrics, self._links, producing, uses_ancestors=True
        )

    def _select_from_run(self, selector: _Selector) -> _MetricSelection:
        if selector == _ANY:
            return self._match(
                "the steps before this filter in its run",
                self._metrics,
                self._run_links,
                self._executions,
                uses_ancestors=False,
            )
        number = self.steps.resolve(*selector)
        in_step = pl.col("step_number") == number
        return self._match(
            self.steps.label(number),
            self._metrics.filter(in_step),
            self._run_links,
            self._executions.filter(in_step),
            uses_ancestors=True,
            step_number=number,
        )

    def _match(
        self,
        description: str,
        metrics: pl.DataFrame,
        links: pl.DataFrame,
        executions: pl.DataFrame,
        *,
        uses_ancestors: bool,
        step_number: int | None = None,
    ) -> _MetricSelection:
        metrics = metrics.select("artifact_id").unique()
        subjects = _prefer_executions(
            links.join(
                metrics,
                left_on="target_artifact_id",
                right_on="artifact_id",
                how="semi",
            ),
            executions,
        )
        pairs = _match_descendants(self._items, metrics, subjects, self._run_links)
        if pairs.is_empty() and uses_ancestors:
            pairs = _match_measured_ancestors(self._items, subjects, self._run_links)
        _check_attribution(
            subjects.join(
                pairs, left_on="target_artifact_id", right_on="metric_id", how="semi"
            ),
            self._executions,
            description,
        )
        return _MetricSelection(
            description=description,
            metric_ids=metrics["artifact_id"].sort().to_list(),
            pairs=pairs.sort("passthrough_id", "metric_id"),
            step_number=step_number,
            uses_ancestors=uses_ancestors,
        )


_ANY: _Selector = (None, None)


def _prefer_executions(links: pl.DataFrame, executions: pl.DataFrame) -> pl.DataFrame:
    """Drop other executions' links to each artifact that these executions linked.

    Executions that write equal content share one artifact, which then carries
    the parents that every one of them recorded.
    """
    own = links.join(executions, on="execution_run_id", how="semi")
    return pl.concat([own, links.join(own, on="target_artifact_id", how="anti")])


def _check_attribution(
    links: pl.DataFrame, known: pl.DataFrame, description: str
) -> None:
    """Raise when other runs recorded a metric for different artifacts.

    This happens when metrics are given as bare artifact IDs, because nothing
    then says which of the executions with equal content is meant.
    """
    parents = links.group_by("target_artifact_id", "execution_run_id").agg(
        pl.col("source_artifact_id").sort().str.join(",")
    )
    elsewhere = parents.join(known, on="execution_run_id", how="anti")
    unclear = (
        parents.join(elsewhere, on="target_artifact_id", how="semi")
        .group_by("target_artifact_id")
        .agg(pl.col("source_artifact_id").n_unique())
        .filter(pl.col("source_artifact_id") > 1)["target_artifact_id"]
    )
    if not unclear.is_empty():
        msg = (
            f"Several executions recorded metric {unclear.sort()[0]} for different "
            f"artifacts, and {description} does not tell which one to use. Pass the "
            "output of the scoring step as the 'metrics' input."
        )
        raise ValueError(msg)


def _match_descendants(
    items: pl.DataFrame,
    metrics: pl.DataFrame,
    subjects: pl.DataFrame,
    links: pl.DataFrame,
) -> pl.DataFrame:
    """Give each metric to its nearest ancestors among the items, ties included."""
    from artisan.provenance.traversal import walk_backward

    others = links.join(
        metrics, left_on="target_artifact_id", right_on="artifact_id", how="anti"
    )
    return walk_backward(
        metrics, items, pl.concat([others, subjects]), on_multiple="all"
    ).select(
        pl.col("target_id").alias("passthrough_id"),
        pl.col("candidate_id").alias("metric_id"),
    )


def _match_measured_ancestors(
    items: pl.DataFrame, subjects: pl.DataFrame, links: pl.DataFrame
) -> pl.DataFrame:
    """Give each item the metrics of its nearest measured ancestors.

    Only a metric's direct parents count as measured. A metric further down
    may describe a sibling of the item instead of their common ancestor.
    """
    from artisan.provenance.traversal import walk_backward

    measured = subjects.select(pl.col("source_artifact_id").alias("artifact_id"))
    return (
        walk_backward(items, measured.unique(), links, on_multiple="all")
        .join(subjects, left_on="target_id", right_on="source_artifact_id")
        .select(
            pl.col("candidate_id").alias("passthrough_id"),
            pl.col("target_artifact_id").alias("metric_id"),
        )
        .unique()
    )


def _build_metric_sources(
    metric_ids: set[str], steps: _RunSteps
) -> list[dict[str, Any]]:
    """Count distinct metric artifacts by the run's step, or None from elsewhere."""
    counts = Counter(steps.first_steps.get(metric_id) for metric_id in metric_ids)
    return [
        {
            "step_number": number,
            "step_name": None if number is None else steps.names.get(number, ""),
            "metric_count": counts[number],
        }
        for number in sorted(counts, key=lambda number: (number is None, number))
    ]


def _check_collision(field: str, step_nums: set[int], steps: _RunSteps) -> None:
    """Raise ValueError if a field comes from multiple steps."""
    if len(step_nums) <= 1:
        return

    lines = [f"Field '{field}' found in metrics from multiple steps:"]
    lines.extend(f"  - {steps.label(number)}" for number in sorted(step_nums))
    lines.append("Add 'step' or 'step_number' to disambiguate:")
    lines.append(f'  {{"metric": "{field}", "step_number": {min(step_nums)}, ...}}')
    raise ValueError("\n".join(lines))


type _ItemMetrics = dict[str, list[tuple[str, dict[str, Any]]]]


def _build_criterion_frame(
    primary: pl.DataFrame,
    criteria: list[Criterion],
    selections: dict[_Selector, _MetricSelection],
    artifact_store: ArtifactStore,
    steps: _RunSteps,
) -> tuple[pl.DataFrame, list[Criterion]]:
    """Give each criterion its own column of values for one chunk of items.

    Selections also record the fields and steps seen, across chunks.
    """
    item_ids = primary["artifact_id"].to_list()
    metrics = {
        selector: _read_item_metrics(
            item_ids,
            selection,
            {c.metric for c in criteria if (c.step, c.step_number) == selector},
            artifact_store,
            steps,
        )
        for selector, selection in selections.items()
    }
    columns = [pl.Series("passthrough_id", item_ids, dtype=pl.String)]
    bound: list[Criterion] = []
    for index, criterion in enumerate(criteria):
        selector = (criterion.step, criterion.step_number)
        if selector == _ANY:
            observed = selections[selector].observed_steps.get(criterion.metric, set())
            _check_collision(criterion.metric, observed, steps)
        values = [
            _single_value(criterion.metric, item_id, metrics[selector], steps)
            for item_id in item_ids
        ]
        column = f"__criterion_{index}"
        columns.append(_value_column(column, criterion.metric, values))
        bound.append(criterion.model_copy(update={"metric": column}))
    return pl.DataFrame(columns), bound


def _read_item_metrics(
    item_ids: list[str],
    selection: _MetricSelection,
    fields: set[str],
    artifact_store: ArtifactStore,
    steps: _RunSteps,
) -> _ItemMetrics:
    """Read the named fields of each item's metrics and record where they were seen."""
    pairs = selection.pairs.filter(pl.col("passthrough_id").is_in(item_ids))
    if pairs.is_empty():
        return {}
    values = _read_fields(pairs["metric_id"].unique().to_list(), fields, artifact_store)
    for metric_id, found in values.items():
        selection.fields.update(found)
        step = steps.first_steps.get(metric_id)
        if step is not None:
            for name, value in found.items():
                if value is not None:
                    selection.observed_steps.setdefault(name, set()).add(step)
    metrics: _ItemMetrics = {}
    for item_id, metric_id in pairs.iter_rows():
        metrics.setdefault(item_id, []).append((metric_id, values.get(metric_id, {})))
    return metrics


def _read_fields(
    metric_ids: list[str], fields: set[str], artifact_store: ArtifactStore
) -> dict[str, dict[str, Any]]:
    """Read named fields from each metric's own JSON; NaN counts as missing."""
    metrics = artifact_store.load_metrics_df(metric_ids).select(
        "artifact_id", "content"
    )
    values = {}
    for metric_id, content in metrics.iter_rows():
        decoded = flatten_dict(json.loads(content))
        values[metric_id] = {
            name: None if _is_nan(decoded[name]) else decoded[name]
            for name in fields & decoded.keys()
        }
    return values


def _is_nan(value: Any) -> bool:
    return isinstance(value, float) and math.isnan(value)


def _single_value(
    metric_field: str, item_id: str, metrics: _ItemMetrics, steps: _RunSteps
) -> Any:
    """Return an item's value for a field, raising when its metrics disagree."""
    found = [
        (metric_id, values[metric_field])
        for metric_id, values in metrics.get(item_id, ())
        if values.get(metric_field) is not None
    ]
    if not found:
        return None
    value = found[0][1]
    if any(other != value for _, other in found):
        lines = [f"Artifact {item_id} has different values of '{metric_field}':"]
        for metric_id, other in found:
            step = steps.first_steps.get(metric_id)
            source = "" if step is None else f" from {steps.label(step)}"
            lines.append(f"  - {other!r} in metric {metric_id}{source}")
        lines.append(
            "Select one scoring step, or reduce the values to one per artifact."
        )
        raise ValueError("\n".join(lines))
    return value


def _value_column(name: str, metric_field: str, values: Sequence[Any]) -> pl.Series:
    """Build a column typed by all of its values, without coercing between kinds."""
    kinds = {type(value) for value in values if value is not None}
    dtype: type[pl.DataType]
    if not kinds:
        dtype = pl.Null
    elif kinds <= {int, float}:
        dtype = pl.Float64 if float in kinds else pl.Int64
    elif kinds == {bool}:
        dtype = pl.Boolean
    elif kinds == {str}:
        dtype = pl.String
    else:
        found = ", ".join(sorted(kind.__name__ for kind in kinds))
        msg = f"Field '{metric_field}' has values that cannot be compared: {found}"
        raise ValueError(msg)
    return pl.Series(name, values, dtype=dtype)


def _missing_field_message(
    metric_field: str, selection: _MetricSelection, artifact_store: ArtifactStore
) -> str:
    """Explain a field that none of the matched metrics has."""
    source = selection.description
    if not selection.metric_ids:
        return f"Cannot read '{metric_field}': there are no metrics in {source}."
    contents = artifact_store.load_metrics_df(selection.metric_ids)["content"]
    fields = {name for item in contents for name in flatten_dict(json.loads(item))}
    if metric_field not in fields:
        return (
            f"No metric in {source} has the field '{metric_field}'. "
            f"Fields: {_shorten(sorted(fields))}."
        )
    message = f"No metric in {source} with the field '{metric_field}' belongs to "
    if selection.uses_ancestors:
        return message + "an artifact being filtered or to an ancestor of one."
    return message + (
        "an artifact being filtered. To use metrics of their ancestors, name the "
        "scoring step in the criterion or pass its output as the 'metrics' input."
    )


def _shorten(names: Iterable[str], limit: int = 50) -> str:
    names = list(names)
    shown = ", ".join(names[:limit]) or "none"
    return shown if len(names) <= limit else f"{shown} and {len(names) - limit} more"


@dataclass(frozen=True)
class _ChunkEvaluation:
    passed_ids: list[str]
    pass_counts: list[int]
    funnel_counts: list[int]


def _evaluate_chunk(wide: pl.DataFrame, criteria: list[Criterion]) -> _ChunkEvaluation:
    comparisons = wide.select(
        _criterion_to_expr(criterion).fill_null(False) for criterion in criteria
    )
    pass_counts = []
    funnel_counts = [wide.height]
    cumulative: pl.Series | None = None
    for comparison in comparisons.iter_columns():
        count = cast(int, comparison.sum())
        pass_counts.append(count)
        cumulative = comparison if cumulative is None else cumulative & comparison
        funnel_counts.append(cast(int, cumulative.sum()))
    assert cumulative is not None
    return _ChunkEvaluation(
        wide["passthrough_id"].filter(cumulative).to_list(),
        pass_counts,
        funnel_counts,
    )


def _build_funnel(criteria: list[Criterion], counts: list[int]) -> list[dict[str, Any]]:
    """Build cumulative-funnel rows from progressive pass counts.

    Args:
        criteria: One criterion per funnel stage after "All evaluated".
        counts: Cumulative counts; ``counts[0]`` is all evaluated and
            ``counts[i + 1]`` is the count after applying criterion ``i``.

    Returns:
        Funnel rows with label, count, and per-stage eliminated delta. The
        first row (``All evaluated``) has no ``eliminated`` key.
    """
    funnel: list[dict[str, Any]] = [{"label": "All evaluated", "count": counts[0]}]
    for i, crit in enumerate(criteria):
        count = counts[i + 1]
        prev_count = funnel[-1]["count"]
        funnel.append(
            {
                "label": f"+ {crit.metric} {crit.operator} {crit.value}",
                "count": count,
                "eliminated": prev_count - count,
            }
        )
    return funnel


def _numeric_values(values: pl.Series) -> pl.Series:
    """Select values usable in numeric summaries without changing comparisons."""
    numeric = values.drop_nulls().cast(pl.Float64, strict=False).drop_nulls()
    return numeric.filter(numeric.is_finite())


def _assemble_diagnostics(
    *,
    total_input: int,
    total_evaluated: int,
    total_metrics_discovered: int,
    total_passed: int,
    metric_sources: list[dict[str, Any]],
    criteria: list[dict[str, Any]],
    funnel: list[dict[str, Any]],
) -> dict[str, Any]:
    """Assemble the filter diagnostics.

    Args:
        total_input: Passthrough artifacts entering the filter.
        total_evaluated: Artifacts actually evaluated.
        total_metrics_discovered: Distinct metrics discovered.
        total_passed: Artifacts passing all criteria.
        metric_sources: Per-step metric-source descriptors.
        criteria: Per-criterion diagnostics rows.
        funnel: Cumulative AND funnel rows.

    Returns:
        The diagnostics dict.
    """
    return {
        "total_input": total_input,
        "total_evaluated": total_evaluated,
        "total_metrics_discovered": total_metrics_discovered,
        "total_passed": total_passed,
        "metric_sources": metric_sources,
        "criteria": criteria,
        "funnel": funnel,
    }


class _DiagnosticsAccumulator:
    """Accumulate filter diagnostics across evaluation chunks.

    Maintains running counts, min/max, sum/count for mean, and a progressive
    AND funnel -- all mergeable without holding per-value data in memory.
    """

    def __init__(self, criteria: list[Criterion]) -> None:
        self.total_evaluated: int = 0

        self._pass_counts: list[int] = [0] * len(criteria)
        self._mins: list[float] = [float("inf")] * len(criteria)
        self._maxs: list[float] = [float("-inf")] * len(criteria)
        self._sums: list[float] = [0.0] * len(criteria)
        self._non_null_counts: list[int] = [0] * len(criteria)

        self._funnel_counts: list[int] = [0] * (len(criteria) + 1)

    @property
    def total_passed(self) -> int:
        return self._funnel_counts[-1]

    def update(
        self,
        wide_chunk: pl.DataFrame,
        bound_criteria: list[Criterion],
        evaluation: _ChunkEvaluation,
    ) -> None:
        """Ingest one chunk and update running statistics and funnel counts."""
        self.total_evaluated += wide_chunk.height

        for i, criterion in enumerate(bound_criteria):
            self._pass_counts[i] += evaluation.pass_counts[i]
            numeric = _numeric_values(wide_chunk[criterion.metric])
            if numeric.len() > 0:
                col_min = cast(float, numeric.min())
                col_max = cast(float, numeric.max())
                self._mins[i] = min(self._mins[i], col_min)
                self._maxs[i] = max(self._maxs[i], col_max)
                self._sums[i] += float(numeric.sum())
                self._non_null_counts[i] += numeric.len()

        for i, count in enumerate(evaluation.funnel_counts):
            self._funnel_counts[i] += count

    def finalize(
        self,
        criteria: list[Criterion],
        resolved_steps: list[int | None],
        metric_sources: list[dict[str, Any]],
        total_input: int,
        total_passed: int,
        total_metrics_discovered: int,
    ) -> dict[str, Any]:
        """Produce the final diagnostics dict from accumulated statistics."""
        criteria_diagnostics = []
        for i, crit in enumerate(criteria):
            stats: dict[str, Any] = {}
            if self._non_null_counts[i] > 0:
                mean_val = self._sums[i] / self._non_null_counts[i]
                stats = {
                    "min": self._mins[i],
                    "max": self._maxs[i],
                    "mean": round(mean_val, 6),
                }

            criteria_diagnostics.append(
                {
                    "metric": crit.metric,
                    "operator": crit.operator,
                    "value": crit.value,
                    "pass_count": self._pass_counts[i],
                    "resolved_from_step": resolved_steps[i],
                    "stats": stats,
                }
            )

        return _assemble_diagnostics(
            total_input=total_input,
            total_evaluated=self.total_evaluated,
            total_metrics_discovered=total_metrics_discovered,
            total_passed=total_passed,
            metric_sources=metric_sources,
            criteria=criteria_diagnostics,
            funnel=_build_funnel(criteria, self._funnel_counts),
        )
