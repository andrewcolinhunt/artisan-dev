"""Provenance traversal and lineage utilities."""

from __future__ import annotations

from artisan.errors import LineageAmbiguityError
from artisan.provenance.projection import (
    AncestorSpec,
    AnchorSpec,
    DescendantSpec,
    LineageHopSpec,
    project_lineage,
)
from artisan.provenance.reader import ProvenanceEdges, provenance_edges
from artisan.provenance.traversal import walk_backward, walk_forward

__all__ = [
    "AncestorSpec",
    "AnchorSpec",
    "DescendantSpec",
    "LineageAmbiguityError",
    "LineageHopSpec",
    "ProvenanceEdges",
    "project_lineage",
    "provenance_edges",
    "walk_backward",
    "walk_forward",
]
