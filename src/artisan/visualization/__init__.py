"""Artisan visualization: provenance graphs, analytics."""

from __future__ import annotations

from artisan.errors import LineageAmbiguityError
from artisan.provenance.projection import (
    AncestorSpec,
    AnchorSpec,
    DescendantSpec,
    LineageHopSpec,
    project_lineage,
)
from artisan.visualization.graph import (
    build_macro_graph,
    build_micro_graph,
    display_provenance_stepper,
    get_max_step_number,
    render_macro_graph,
    render_micro_graph,
    render_micro_graph_steps,
)
from artisan.visualization.history import read_history
from artisan.visualization.inspect import (
    inspect_arrays,
    inspect_commands,
    inspect_csv,
    inspect_delivery_diagnostics,
    inspect_executions,
    inspect_failures,
    inspect_membership,
    inspect_metrics,
    inspect_pipeline,
    inspect_step,
    inspect_step_logs,
    inspect_worker_log,
)
from artisan.visualization.outcomes import (
    MetricEvidenceRef,
    MetricFieldSchema,
    MetricMeasurement,
    MetricObservation,
    MetricObservationSet,
    MetricSchema,
    OutcomeSelection,
    ResolvedOutcomeSelection,
    SelectedMetadata,
    read_metric_observations,
    read_metric_schema,
)
from artisan.visualization.reuse import ReuseExplanation, explain_reuse
from artisan.visualization.timing import PipelineTimings

__all__ = [
    "AncestorSpec",
    "AnchorSpec",
    "DescendantSpec",
    "LineageAmbiguityError",
    "LineageHopSpec",
    "MetricEvidenceRef",
    "MetricFieldSchema",
    "MetricMeasurement",
    "MetricObservation",
    "MetricObservationSet",
    "MetricSchema",
    "OutcomeSelection",
    "PipelineTimings",
    "ResolvedOutcomeSelection",
    "ReuseExplanation",
    "SelectedMetadata",
    "build_macro_graph",
    "build_micro_graph",
    "display_provenance_stepper",
    "explain_reuse",
    "get_max_step_number",
    "inspect_arrays",
    "inspect_commands",
    "inspect_csv",
    "inspect_delivery_diagnostics",
    "inspect_executions",
    "inspect_failures",
    "inspect_membership",
    "inspect_metrics",
    "inspect_pipeline",
    "inspect_step",
    "inspect_step_logs",
    "inspect_worker_log",
    "project_lineage",
    "read_history",
    "read_metric_observations",
    "read_metric_schema",
    "render_macro_graph",
    "render_micro_graph",
    "render_micro_graph_steps",
]
