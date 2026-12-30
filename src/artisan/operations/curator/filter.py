"""Curator operation that filters artifacts by structured metric criteria.

Matches metrics to artifacts by lineage, evaluates AND'd criteria, and returns
the IDs of passthrough artifacts that pass all criteria.
"""

from __future__ import annotations

import json
import logging
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum, auto
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NamedTuple, cast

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
    passthrough artifacts, following the executions that led to it. When a
    criterion names a step, or ``metrics`` is given, and none of those metrics
    descends from any passthrough artifact, each artifact takes the metrics of
    its nearest measured ancestor instead. The diagnostics record this as
    ``uses_ancestor_metrics``.

    The step fails rather than choosing between different values for one
    artifact, or when a criterion names an unknown field or step.

    The step always runs, because steps outside its inputs can add metrics. A step
    after it is reused if it receives the same artifacts in the same order.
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
    cacheable: ClassVar[bool] = False

    class Params(BaseModel):
        """Filter operation parameters."""

        criteria: list[Criterion] = Field(
            default=[],
            description="AND'd filter criteria to evaluate.",
        )
        passthrough_failures: bool = Field(
            default=False,
            description=(
                "If True, pass all artifacts through regardless of criteria "
                "(diagnostics still computed)."
            ),
        )
        chunk_size: int = Field(
            default=100_000,
            gt=0,
            description=(
                "Number of passthrough artifacts per hydration/evaluation chunk."
            ),
        )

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
                not exist, no metric has a criterion's field or belongs to an
                artifact being filtered, the matched metrics leave more than
                one value to choose from, or an artifact ID leaves open which
                metrics match.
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
            "metrics" in inputs,
            step_number,
            artifact_store.provenance,
        )
        selections = matcher.select(self.params.criteria)
        pairs = pl.concat([item.pairs for item in selections.values()])
        metric_ids = pairs["metric_id"].unique().sort().to_list()
        values = _read_fields(
            metric_ids,
            {criterion.metric for criterion in self.params.criteria},
            artifact_store,
            self.params.chunk_size,
        )
        sources = [
            _resolve_criterion(
                criterion.metric,
                selections[criterion.step, criterion.step_number],
                values,
                matcher.steps,
                artifact_store,
            )
            for criterion in self.params.criteria
        ]
        wide, bound = _build_criterion_frame(
            passthrough_df, self.params.criteria, sources
        )
        accumulator = _DiagnosticsAccumulator(self.params.criteria)
        passed_ids: list[str] = []

        for chunk_start in range(0, wide.height, self.params.chunk_size):
            chunk = wide.slice(chunk_start, self.params.chunk_size)
            evaluation = _evaluate_chunk(chunk, bound)
            accumulator.update(chunk, bound, evaluation)
            if not self.params.passthrough_failures:
                passed_ids.extend(evaluation.passed_ids)

        total_passed = accumulator.total_passed
        diagnostics = accumulator.finalize(
            criteria=self.params.criteria,
            sources=sources,
            metric_sources=_build_metric_sources(pairs, matcher.steps),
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
    """Name the run's steps before the filter."""

    names: dict[int, str]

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


@dataclass(frozen=True)
class _MetricSelection:
    """The metrics that one selector allows and the items they belong to.

    ``pairs`` holds ``[passthrough_id, metric_id, step_number]``. The step is the
    first in this run that accepted the metric, or null for one from elsewhere.
    ``is_explicit`` tells whether a step was named or metrics were given.
    """

    description: str
    metric_ids: list[str]
    pairs: pl.DataFrame
    step_number: int | None
    is_explicit: bool
    uses_ancestors: bool


class _MetricMatcher:
    """Match metrics to items by following what each output was made from."""

    def __init__(
        self,
        items: pl.DataFrame,
        metrics_given: bool,
        step_number: int,
        provenance: ProvenanceStore,
    ) -> None:
        lineage = provenance.load_accepted_lineage(before_step=step_number)
        self._items = items.select("artifact_id").unique()
        self._metrics_given = metrics_given
        self._outputs = lineage.outputs
        self._parents = lineage.parents
        self._links = lineage.parents.drop_nulls("parent_id").select(
            source_artifact_id="parent_id", target_artifact_id="output_id"
        )
        self._artifacts = pl.concat(
            [
                self._outputs.select("output_id", "artifact_id"),
                self._parents.drop_nulls("parent_id").select(
                    output_id="parent_id", artifact_id="parent_artifact_id"
                ),
            ]
        ).unique()
        self.steps = _RunSteps(
            {
                number: name
                for number, name in provenance.load_step_name_map().items()
                if number < step_number
            }
        )

    def select(self, criteria: list[Criterion]) -> dict[_Selector, _MetricSelection]:
        """Match each distinct selector separately, keeping their metrics apart."""
        if self._metrics_given:
            named = next((c for c in criteria if (c.step, c.step_number) != _ANY), None)
            if named is not None:
                msg = (
                    f"The criterion on '{named.metric}' names a step, but the "
                    "'metrics' input already decides which metrics are used. "
                    "Remove the step from the criterion, or the 'metrics' input."
                )
                raise ValueError(msg)
            given = pl.col("input_role") == "metrics"
            return {_ANY: self._match("the 'metrics' input", given)}
        return {
            selector: self._select_from_run(selector)
            for selector in dict.fromkeys((c.step, c.step_number) for c in criteria)
        }

    def _select_from_run(self, selector: _Selector) -> _MetricSelection:
        if selector == _ANY:
            return self._match(
                "the steps before this filter in its run",
                pl.col("step_number").is_not_null(),
                is_explicit=False,
            )
        number = self.steps.resolve(*selector)
        return self._match(
            self.steps.label(number),
            pl.col("step_number") == number,
            step_number=number,
        )

    def _match(
        self,
        description: str,
        scope: pl.Expr,
        *,
        step_number: int | None = None,
        is_explicit: bool = True,
    ) -> _MetricSelection:
        metrics = (
            self._outputs.filter(scope, pl.col("artifact_type") == ArtifactTypes.METRIC)
            .select("output_id", metric_id="artifact_id")
            .unique()
        )
        pairs = (
            self._nearest(metrics, self._items)
            .join(metrics, on="output_id")
            .rename({"found_id": "passthrough_id"})
        )
        uses_ancestors = is_explicit and pairs.is_empty()
        if uses_ancestors:
            pairs = self._match_measured_ancestors(metrics)
        first_steps = self._outputs.group_by("output_id").agg(
            pl.col("step_number").min()
        )
        return _MetricSelection(
            description=description,
            metric_ids=metrics["metric_id"].unique().sort().to_list(),
            pairs=pairs.join(first_steps, on="output_id")
            .group_by("passthrough_id", "metric_id")
            .agg(pl.col("step_number").min())
            .sort("passthrough_id", "metric_id"),
            step_number=step_number,
            is_explicit=is_explicit,
            uses_ancestors=uses_ancestors,
        )

    def _match_measured_ancestors(self, metrics: pl.DataFrame) -> pl.DataFrame:
        """Give each item the metrics of its nearest measured ancestors.

        Only a metric's direct parents count as measured. A metric further down
        may describe a sibling of the item instead of their common ancestor.
        """
        measured = metrics.join(self._parents, on="output_id").rename(
            {"parent_artifact_id": "found_id"}
        )
        items = (
            self._outputs.filter(pl.col("input_role") == "passthrough")
            .select("output_id", passthrough_id="artifact_id")
            .unique()
        )
        nearest = self._nearest(
            items, measured.select(artifact_id="found_id").drop_nulls().unique()
        )
        pairs = (
            nearest.join(items, on="output_id")
            .select("passthrough_id", "found_id")
            .join(measured, on="found_id")
            .select("passthrough_id", "metric_id", "output_id")
        )
        _require_clear(
            self._artifacts.join(
                _with_different_answers(measured), on="output_id"
            ).join(pairs, on="output_id", how="semi")
        )
        return pairs

    def _nearest(self, starts: pl.DataFrame, wanted: pl.DataFrame) -> pl.DataFrame:
        """Return each output's nearest ancestors among artifacts, ties included.

        Raises:
            ValueError: If the way there leads through an artifact ID that may
                stand for outputs with other ancestors.
        """
        targets = self._artifacts.join(wanted, on="artifact_id", how="semi")
        unclear = self._unclear_outputs(targets)
        reached = self._walk(starts, pl.concat([targets, unclear]))
        found = reached.join(targets, left_on="target_id", right_on="output_id")
        _require_clear(
            reached.join(found, on="output_id", how="anti").select(
                artifact_id="target_artifact_id"
            )
        )
        return found.select("output_id", found_id="artifact_id").unique()

    def _unclear_outputs(self, targets: pl.DataFrame) -> pl.DataFrame:
        """Find artifact IDs whose possible outputs lead to different targets."""
        options = (
            self._parents.filter(pl.col("output_id") != pl.col("recorded_by"))
            .select("output_id", "recorded_by")
            .unique()
            .join(targets, on="output_id", how="anti")
        )
        unclear = targets.clear()
        while not options.is_empty():
            reached = self._walk(
                options.select(output_id="recorded_by"), pl.concat([targets, unclear])
            )
            answers = options.join(
                reached.select(recorded_by="output_id", found_id="target_artifact_id"),
                on="recorded_by",
                how="left",
            )
            more = self._artifacts.join(
                _with_different_answers(answers), on="output_id", how="semi"
            ).join(unclear, on="output_id", how="anti")
            if more.is_empty():
                break
            unclear = pl.concat([unclear, more])
        return unclear

    def _walk(self, starts: pl.DataFrame, targets: pl.DataFrame) -> pl.DataFrame:
        from artisan.provenance.traversal import walk_backward

        return (
            walk_backward(
                starts.select(artifact_id="output_id").unique(),
                targets.select(artifact_id="output_id"),
                self._links,
                on_multiple="all",
            )
            .join(
                targets.select(target_id="output_id", target_artifact_id="artifact_id"),
                on="target_id",
            )
            .rename({"candidate_id": "output_id"})
        )


_ANY: _Selector = (None, None)


def _with_different_answers(answers: pl.DataFrame) -> pl.DataFrame:
    """Find the artifact IDs whose possible outputs do not all have equal answers."""
    return (
        answers.filter(pl.col("output_id") != pl.col("recorded_by"))
        .group_by("output_id", "recorded_by")
        .agg(pl.col("found_id").drop_nulls().unique().sort().str.join(","))
        .group_by("output_id")
        .agg(pl.col("found_id").n_unique())
        .filter(pl.col("found_id") > 1)
        .select("output_id")
    )


def _require_clear(unclear: pl.DataFrame) -> None:
    """Raise when a match depends on what an artifact ID alone does not tell."""
    if unclear.is_empty():
        return
    artifact_id = unclear["artifact_id"].sort()[0]
    msg = (
        f"Artifact {artifact_id} was passed by its ID alone, but "
        "several executions made it from different artifacts, so it is unclear "
        "which metrics belong together. Pass the output of the step that made it "
        "instead of the ID, to this filter and to the steps before it."
    )
    raise ValueError(msg)


def _build_metric_sources(
    pairs: pl.DataFrame, steps: _RunSteps
) -> list[dict[str, Any]]:
    """Count distinct metric artifacts by the run's step, or None from elsewhere."""
    counts = (
        pairs.group_by("step_number")
        .agg(pl.col("metric_id").n_unique())
        .sort("step_number", nulls_last=True)
    )
    return [
        {
            "step_number": number,
            "step_name": None if number is None else steps.names.get(number, ""),
            "metric_count": count,
        }
        for number, count in counts.iter_rows()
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


class _FieldValue(NamedTuple):
    item_id: str
    metric_id: str
    step_number: int | None
    value: Any


@dataclass(frozen=True)
class _CriterionSource:
    """One criterion's value for each item that has one, and where they came from."""

    values: dict[str, Any]
    step_number: int | None
    uses_ancestors: bool


def _resolve_criterion(
    metric_field: str,
    selection: _MetricSelection,
    values: dict[str, dict[str, Any]],
    steps: _RunSteps,
    artifact_store: ArtifactStore,
) -> _CriterionSource:
    """Take one value of a field per item, raising where the metrics leave a choice."""
    found = [
        _FieldValue(item_id, metric_id, number, values[metric_id][metric_field])
        for item_id, metric_id, number in selection.pairs.iter_rows()
        if metric_field in values[metric_id]
    ]
    if not found:
        _check_field_exists(metric_field, selection, artifact_store)
    found = [item for item in found if item.value is not None]
    numbers = {item.step_number for item in found}
    if not selection.is_explicit:
        _check_collision(metric_field, cast("set[int]", numbers), steps)
    step_number = selection.step_number
    if step_number is None and len(numbers) == 1:
        step_number = numbers.pop()
    return _CriterionSource(
        values=_single_values(metric_field, found, steps),
        step_number=step_number,
        uses_ancestors=selection.uses_ancestors,
    )


def _build_criterion_frame(
    primary: pl.DataFrame,
    criteria: list[Criterion],
    sources: list[_CriterionSource],
) -> tuple[pl.DataFrame, list[Criterion]]:
    """Give each criterion its own column of values, in the order of the items."""
    item_ids = primary["artifact_id"].to_list()
    columns = [pl.Series("passthrough_id", item_ids, dtype=pl.String)]
    bound: list[Criterion] = []
    for index, (criterion, source) in enumerate(zip(criteria, sources, strict=True)):
        column = f"__criterion_{index}"
        values = [source.values.get(item_id) for item_id in item_ids]
        columns.append(_value_column(column, criterion.metric, values))
        bound.append(criterion.model_copy(update={"metric": column}))
    return pl.DataFrame(columns), bound


def _read_fields(
    metric_ids: list[str],
    fields: set[str],
    artifact_store: ArtifactStore,
    chunk_size: int,
) -> dict[str, dict[str, Any]]:
    """Read named fields from each metric's own JSON; NaN counts as missing."""
    values = {}
    for start in range(0, len(metric_ids), chunk_size):
        metrics = artifact_store.load_metrics_df(
            metric_ids[start : start + chunk_size]
        ).select("artifact_id", "content")
        for metric_id, content in metrics.iter_rows():
            decoded = flatten_dict(json.loads(content))
            values[metric_id] = {
                name: None if _is_nan(decoded[name]) else decoded[name]
                for name in fields & decoded.keys()
            }
    return values


def _is_nan(value: Any) -> bool:
    return isinstance(value, float) and math.isnan(value)


def _single_values(
    metric_field: str, found: list[_FieldValue], steps: _RunSteps
) -> dict[str, Any]:
    """Return each item's value for a field, raising when its metrics disagree."""
    by_item: dict[str, list[_FieldValue]] = {}
    for item in found:
        by_item.setdefault(item.item_id, []).append(item)
    for item_id, items in by_item.items():
        if all(item.value == items[0].value for item in items):
            continue
        lines = [f"Artifact {item_id} has different values of '{metric_field}':"]
        for item in items:
            number = item.step_number
            source = "" if number is None else f" from {steps.label(number)}"
            lines.append(f"  - {item.value!r} in metric {item.metric_id}{source}")
        lines.append(
            "Select one scoring step, or reduce the values to one per artifact."
        )
        raise ValueError("\n".join(lines))
    return {item_id: items[0].value for item_id, items in by_item.items()}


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


def _check_field_exists(
    metric_field: str, selection: _MetricSelection, artifact_store: ArtifactStore
) -> None:
    """Raise unless the field is only missing from the metrics of these items."""
    source = selection.description
    if not selection.metric_ids:
        msg = f"Cannot read '{metric_field}': there are no metrics in {source}."
        raise ValueError(msg)
    contents = artifact_store.load_metrics_df(selection.metric_ids)["content"]
    fields = {name for item in contents for name in flatten_dict(json.loads(item))}
    if metric_field not in fields:
        msg = (
            f"No metric in {source} has the field '{metric_field}'. "
            f"Fields: {_shorten(sorted(fields))}."
        )
        raise ValueError(msg)
    if not selection.pairs.is_empty():
        return
    msg = f"No metric in {source} belongs to an artifact being filtered"
    if selection.is_explicit:
        msg += " or to an ancestor of one."
    else:
        msg += (
            ". To use metrics of their ancestors, name the scoring step in the "
            "criterion or pass its output as the 'metrics' input."
        )
    raise ValueError(msg)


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
        sources: list[_CriterionSource],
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
                    "resolved_from_step": sources[i].step_number,
                    "uses_ancestor_metrics": sources[i].uses_ancestors,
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
