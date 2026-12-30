"""Portable curator provenance preserves original typed relation columns."""

from __future__ import annotations

from pathlib import Path

import polars as pl
from fixtures.curator_steps import run_curator
from fixtures.retained_acceptance import admit_case, commit_receipt, open_committer

from artisan.operations.curator.declare_lineage import DeclareLineage
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.publication import export_publication


def test_declared_relations_survive_an_export(tmp_path: Path) -> None:
    storage = StorageConfig()
    committer = open_committer(
        str(tmp_path / "source"), storage.filesystem(), storage, initialize=True
    )
    _, receipt = admit_case(committer, tmp_path, kind="file")
    commit_receipt(committer, receipt)
    reader = RetainedReader(committer)
    original = reader.read_unit(receipt.delivery.delivery_id)
    config_outputs = next(
        group.occurrences for group in original.outputs if group.role == "config"
    )
    step = run_curator(
        committer,
        DeclareLineage,
        {
            "parents": (*original.support, original.support[0]),
            "children": config_outputs,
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

    live_store = ArtifactStore(committer.delta_root, files_root=committer.files_root)
    expected = declared(live_store)
    assert expected["source_role"].unique().to_list() == ["parents"]
    assert expected["target_role"].unique().to_list() == ["children"]
    publication = export_publication(live_store, tmp_path / "bundle", redact=())
    assert declared(publication.open_store()).equals(expected)
