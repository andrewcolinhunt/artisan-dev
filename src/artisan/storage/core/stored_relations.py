"""Resolve required references for an artifact selected only by its content ID."""

from __future__ import annotations

from collections.abc import Callable, Collection, Iterable, Mapping

import polars as pl

from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.provenance.occurrence import OccurrenceAddress, ReferenceContext
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.stored_content import read_stored_content
from artisan.storage.io.retained_commit import RetainedCommitter


class StoredRelations:
    """Resolve direct associations and required references by artifact ID."""

    def __init__(self, committer: RetainedCommitter) -> None:
        self._committer = committer
        self._artifacts: dict[str, Artifact] = {}
        self._view = FixedStoreView(committer, committer.capture_snapshot())
        self._direct = self._view.artifact_edges(direct=True).collect()
        self._evidence = _reference_evidence(self._view)

    def artifact(self, artifact_id: str) -> Artifact:
        """Return the hydrated content of one stored artifact."""
        if artifact_id not in self._artifacts:
            rows = (
                self._view.committed_index()
                .filter(pl.col("artifact_id") == artifact_id)
                .select("artifact_id", "artifact_type")
                .collect()
            )
            types = dict(rows.iter_rows())
            self._artifacts.update(
                read_stored_content(types, self._committer, view=self._view)
            )
        return self._artifacts[artifact_id]

    def references(
        self, artifact_id: str, supplied: Iterable[Artifact]
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """Resolve referents and direct parents required by the artifact's type."""
        given = {}
        for item in supplied:
            assert item.artifact_id is not None
            given[item.artifact_id] = item
        self._artifacts.update(given)
        return _resolve_references(
            artifact_id, self.artifact, self._direct, given.keys(), self._evidence
        )


def _reference_evidence(
    view: FixedStoreView,
) -> dict[str, tuple[set[str], set[str]]]:
    """Read prior hard-reference context directly from flat provenance tables."""
    evidence: dict[str, tuple[set[str], set[str]]] = {}
    settled = (
        view.scan_raw(TablePath.UNITS)
        .filter(
            pl.col("status").is_in(["completed", "reused"])
            & pl.col("replay_of_unit_id").is_null()
        )
        .select("unit_id")
    )
    ref_edges = (
        view.scan_raw(TablePath.PROVENANCE_EDGES)
        .filter(pl.col("relation") == "reference")
        .join(settled, on="unit_id", how="semi")
        .select("unit_id", "source_key", "source_artifact_id", "target_artifact_id")
        .collect()
    )
    if not ref_edges.is_empty():
        assoc_edges = (
            view.scan_raw(TablePath.PROVENANCE_EDGES)
            .filter(pl.col("relation") == "association")
            .join(settled, on="unit_id", how="semi")
            .select("unit_id", "target_key", "source_artifact_id")
            .collect()
        )
        assoc_by_target: dict[tuple[str, str], set[str]] = {}
        for uid, tkey, said in assoc_edges.iter_rows():
            assoc_by_target.setdefault((uid, tkey), set()).add(said)
        for uid, skey, said, taid in ref_edges.iter_rows():
            members, parents = evidence.setdefault(said, (set(), set()))
            members.add(taid)
            parents.update(assoc_by_target.get((uid, skey), ()))

    ctx_rows = (
        view.scan_raw(TablePath.PROVENANCE_CONTEXT)
        .filter(pl.col("kind").is_in(["reference", "reference_direct_parent"]))
        .join(settled, on="unit_id", how="semi")
        .collect()
    )
    if not ctx_rows.is_empty():
        occ_rows = (
            view.scan_raw(TablePath.PROVENANCE_OCCURRENCES)
            .join(settled, on="unit_id", how="semi")
            .select("unit_id", "occurrence_key", "artifact_id")
            .unique()
            .collect()
        )
        key_to_aid = {(uid, okey): aid for uid, okey, aid in occ_rows.iter_rows()}
        for row in ctx_rows.iter_rows(named=True):
            mkey = row["member_key"]
            if not mkey:
                continue
            said = key_to_aid.get((row["unit_id"], row["primary_key"]))
            maid = key_to_aid.get((row["unit_id"], mkey))
            if said is None or maid is None:
                continue
            members, parents = evidence.setdefault(said, (set(), set()))
            if row["kind"] == "reference":
                members.add(maid)
            else:
                parents.add(maid)
    return evidence


def _resolve_references(
    source: str,
    read_artifact: Callable[[str], Artifact],
    direct: pl.DataFrame,
    candidates: Collection[str],
    evidence: Mapping[str, tuple[set[str], set[str]]],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    artifact = read_artifact(source)
    captured_members, captured_parents = evidence.get(source, (set(), set()))
    parents = tuple(
        sorted(
            set(
                direct.filter(pl.col("target_artifact_id") == source)[
                    "source_artifact_id"
                ]
            )
            | captured_parents
        )
    )
    available = {*candidates, *parents, *captured_members}
    addresses = {
        item: OccurrenceAddress(
            invocation_id="stored-content", role="content", index=index
        )
        for index, item in enumerate(sorted(available))
    }
    references = ArtifactTypeDef.get(
        artifact.artifact_type
    ).resolve_required_references(
        artifact,
        ReferenceContext(
            {addresses[item]: read_artifact(item) for item in available},
            direct_parents=tuple(addresses[item] for item in parents),
        ),
    )
    return tuple(sorted({item.artifact_id for item in references})), parents
