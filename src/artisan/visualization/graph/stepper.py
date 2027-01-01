"""Interactive provenance graph stepper for Jupyter notebooks.

This module provides a widget to step through provenance graph visualization
one step at a time, showing the cumulative graph build-up.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any

from fsspec import AbstractFileSystem

from artisan.utils.path import uri_join, uri_parent
from artisan.visualization.graph.micro import render_micro_graph_steps

if TYPE_CHECKING:
    import ipywidgets


def display_provenance_stepper(
    delta_root: str | os.PathLike[str],
    output_dir: str | os.PathLike[str] | None = None,
    storage_options: dict[str, str] | None = None,
    fs: AbstractFileSystem | None = None,
    *,
    files_root: str | os.PathLike[str] | None = None,
) -> ipywidgets.VBox:
    """Display an interactive widget to step through provenance graph evolution.

    Renders all steps upfront, then provides a slider to navigate through them.
    Each step shows all nodes and edges from steps 0 through that step.

    Args:
        delta_root: Path to Delta Lake root directory.
        output_dir: Directory to write step images. Defaults to
            {delta_root}/../images (e.g., runs/images alongside runs/delta).
        storage_options: Delta-rs storage options for cloud backends.
        fs: Filesystem for existence checks.
        files_root: Managed carrier root; required for nonlocal/custom storage.

    Returns:
        ipywidgets VBox containing the stepper widget.

    Raises:
        ImportError: If ipywidgets is not installed.
    """
    try:
        import ipywidgets as widgets
        from IPython.display import SVG
    except ImportError as e:
        msg = (
            "ipywidgets and IPython are required for the stepper widget. "
            "Install with: pip install ipywidgets"
        )
        raise ImportError(msg) from e

    resolved_delta_root = os.fspath(delta_root)
    if output_dir is None:
        resolved_output_dir = uri_join(uri_parent(resolved_delta_root), "images")
    else:
        resolved_output_dir = os.fspath(output_dir)
    os.makedirs(resolved_output_dir, exist_ok=True)

    rendered_paths = render_micro_graph_steps(
        resolved_delta_root,
        resolved_output_dir,
        format="svg",
        storage_options=storage_options,
        fs=fs,
        files_root=files_root,
    )

    if not rendered_paths:
        label = widgets.Label(value="No pipeline steps to display.")
        return widgets.VBox([label])

    max_step = len(rendered_paths) - 1
    slider = widgets.IntSlider(
        value=max_step,
        min=0,
        max=max_step,
        step=1,
        description="Step:",
        continuous_update=False,
        layout=widgets.Layout(width="400px"),
    )

    step_label = widgets.Label(value=f"{max_step} / {max_step}")

    output = widgets.Output()

    def update_display(change: dict[str, Any]) -> None:
        """Refresh the displayed graph when the slider value changes."""
        step = change["new"]
        step_label.value = f"{step} / {max_step}"
        output.outputs = ()
        output.append_display_data(SVG(filename=str(rendered_paths[step])))  # type: ignore[no-untyped-call,unused-ignore]

    slider.observe(update_display, names="value")

    output.append_display_data(SVG(filename=str(rendered_paths[max_step])))  # type: ignore[no-untyped-call,unused-ignore]

    header = widgets.HBox([slider, step_label])
    return widgets.VBox([header, output])
