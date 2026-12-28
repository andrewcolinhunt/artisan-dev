"""Portable curator provenance preserves original typed relation columns."""

from __future__ import annotations

from pathlib import Path

import polars as pl
from fixtures.curator_steps import run_curator
from fixtures.retained_acceptance import admit_case, open_committer

from artisan.operations.curator.declare_lineage import DeclareLineage
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage import _retained_publication as portable
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.retained_reader import RetainedReader


def test_declared_relations_survive_an_export(tmp_path: Path) -> None:
    storage = StorageConfig()
    committer = open_committer(
        str(tmp_path / "source"), storage.filesystem(), storage, initialize=True
    )
    _, receipt = admit_case(committer, tmp_path, kind="file")
    committer.accept(receipt)
    reader = RetainedReader(committer)
    original = reader.read(receipt)
    step = run_curator(
        committer,
        DeclareLineage,
        {
            "parents": (*original.support, original.support[0]),
            "children": original.output("config"),
        },
        params={"pairing": GroupByStrategy.CROSS_PRODUCT},
    )
    assert step.execution_run_id is not None, step.result.error

    def declared(store: ArtifactStore) -> pl.DataFrame:
        edges = store.provenance.load_edges_df(
            0,
            100,
            include_target_type=True,
            include_roles=True,
            execution_ids={str(step.execution_run_id)},
        )
        return edges.sort(edges.columns)

    expected = declared(ArtifactStore(committer.delta_root))
    assert expected["source_role"].unique().to_list() == ["parents"]
    assert expected["target_role"].unique().to_list() == ["children"]
    publication = portable.export_retained_publication(
        reader, tmp_path / "bundle", redact=()
    )
    assert declared(publication.open_store()).equals(expected)
