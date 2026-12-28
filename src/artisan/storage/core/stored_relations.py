"""Find what accepted results recorded about an artifact that is known only by ID."""

from __future__ import annotations

from collections.abc import Callable, Collection, Iterable, Mapping

import polars as pl

from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.provenance.occurrence import OccurrenceAddress, ReferenceContext
from artisan.storage.core.fixed_store_view import FixedStoreView, capture_store_snapshot
from artisan.storage.core.projected_edges import RetainedProjections
from artisan.storage.core.stored_content import read_stored_content
from artisan.storage.io.retained_commit import RetainedCommitter


class StoredRelations:
    """Find by artifact ID what ordinary accepted results recorded about artifacts.

    This serves an artifact that was selected by its ID alone. The ID does not say
    which of its producers is meant, so all of them count, as they do for a curator.
    """

    def __init__(self, committer: RetainedCommitter) -> None:
        self._committer = committer
        self._artifacts: dict[str, Artifact] = {}
        with committer._read_snapshot() as read:
            view = FixedStoreView(
                committer, capture_store_snapshot(committer, _read=read), _read=read
            )
            self._direct = view.artifact_edges(direct=True).collect()
            self._evidence = _reference_evidence(view.projections())

    def artifact(self, artifact_id: str) -> Artifact:
        """Return the verified content of one stored artifact."""
        if artifact_id not in self._artifacts:
            with self._committer._read_snapshot() as read:
                types = read.stored_types({artifact_id})
                self._artifacts.update(read_stored_content(types, read))
        return self._artifacts[artifact_id]

    def associated(self, artifact_id: str, artifact_type: str) -> tuple[str, ...]:
        """Return the artifacts of one type that were derived directly from this one."""
        members = self._direct.filter(
            (pl.col("source_artifact_id") == artifact_id)
            & (pl.col("target_artifact_type") == artifact_type)
        )["target_artifact_id"]
        return tuple(sorted(set(members)))

    def references(
        self, artifact_id: str, supplied: Iterable[Artifact]
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """Resolve the referents and direct parents that the artifact's type requires.

        ``supplied`` holds the artifact and all others that were selected with it.

        Raises:
            ValueError: If a referent is missing or ambiguous.
        """
        given = {}
        for item in supplied:
            assert item.artifact_id is not None
            given[item.artifact_id] = item
        self._artifacts.update(given)
        return _resolve_references(
            artifact_id, self.artifact, self._direct, given.keys(), self._evidence
        )


def _reference_evidence(
    projections: RetainedProjections,
) -> dict[str, tuple[set[str], set[str]]]:
    """Read prior hard-reference context without turning it into query edges."""
    evidence: dict[str, tuple[set[str], set[str]]] = {}
    for _, projection in projections.values():
        ids = {item.address: item.artifact_id for item in projection.occurrences}
        for reference in projection.references:
            members, parents = evidence.setdefault(
                ids[reference.source], (set(), set())
            )
            members.add(ids[reference.target])
            parents.update(
                ids[edge.source]
                for edge in projection.associations
                if edge.target == reference.source
            )
        for captured in projection.frozen_context.references:
            members, parents = evidence.setdefault(ids[captured.source], (set(), set()))
            members.update(ids[key] for key in captured.members)
            parents.update(ids[key] for key in captured.direct_parents)
    return evidence


def _resolve_references(
    source: str,
    read_artifact: Callable[[str], Artifact],
    direct: pl.DataFrame,
    candidates: Collection[str],
    evidence: Mapping[str, tuple[set[str], set[str]]],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Return the referents and direct parents of one artifact by artifact ID."""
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
