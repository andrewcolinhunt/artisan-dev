"""Bounded provenance reads over real retained direct and collapsed relations."""

from __future__ import annotations

from pathlib import Path

import pytest
from fixtures.retained_inspection import commit_inspection_attempt, inspection_store

from artisan.provenance import provenance_edges
from artisan.schemas import CSVArtifact


@pytest.fixture(scope="module")
def chain(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, list[str]]:
    root = tmp_path_factory.mktemp("retained-provenance") / "delta"
    artifacts = [
        CSVArtifact.draft(
            f"value\n{index}\n".encode(), f"data-{index}.csv", index
        ).finalize()
        for index in range(4)
    ]
    for index, artifact in enumerate(artifacts):
        commit_inspection_attempt(
            root,
            number=index,
            inputs={} if not index else {"source": [artifacts[index - 1]]},
            outputs={"data": [artifact]},
        )
    return root, [artifact.artifact_id for artifact in artifacts]


def test_backward_full_chain(chain: tuple[Path, list[str]]) -> None:
    root, (a, b, c, d) = chain
    result = provenance_edges(str(root), d, direction="backward", depth=3)
    assert result.artifact_type == "csv"
    assert result.original_name == "data-3"
    assert result.edges == [
        {
            "source_artifact_id": c,
            "source_artifact_type": "csv",
            "source_original_name": "data-2",
            "target_artifact_id": d,
            "target_artifact_type": "csv",
            "target_original_name": "data-3",
        },
        {
            "source_artifact_id": b,
            "source_artifact_type": "csv",
            "source_original_name": "data-1",
            "target_artifact_id": c,
            "target_artifact_type": "csv",
            "target_original_name": "data-2",
        },
        {
            "source_artifact_id": a,
            "source_artifact_type": "csv",
            "source_original_name": "data-0",
            "target_artifact_id": b,
            "target_artifact_type": "csv",
            "target_original_name": "data-1",
        },
    ]
    assert result.truncated is False
    assert (result.artifact_id, result.direction, result.depth) == (d, "backward", 3)


def test_backward_depth_bound_truncates(chain: tuple[Path, list[str]]) -> None:
    root, (_, _, c, d) = chain
    result = provenance_edges(str(root), d, direction="backward", depth=1)
    assert result.artifact_type == "csv"
    assert result.original_name == "data-3"
    assert result.edges == [
        {
            "source_artifact_id": c,
            "source_artifact_type": "csv",
            "source_original_name": "data-2",
            "target_artifact_id": d,
            "target_artifact_type": "csv",
            "target_original_name": "data-3",
        }
    ]
    assert result.truncated is True


def test_forward_walk(chain: tuple[Path, list[str]]) -> None:
    root, (a, b, c, _) = chain
    result = provenance_edges(str(root), a, direction="forward", depth=2)
    assert result.artifact_type == "csv"
    assert result.original_name == "data-0"
    assert result.edges == [
        {
            "source_artifact_id": a,
            "source_artifact_type": "csv",
            "source_original_name": "data-0",
            "target_artifact_id": b,
            "target_artifact_type": "csv",
            "target_original_name": "data-1",
        },
        {
            "source_artifact_id": b,
            "source_artifact_type": "csv",
            "source_original_name": "data-1",
            "target_artifact_id": c,
            "target_artifact_type": "csv",
            "target_original_name": "data-2",
        },
    ]
    assert result.truncated is True
    assert result.direction == "forward"


def test_unknown_artifact_is_empty(chain: tuple[Path, list[str]]) -> None:
    root, _ = chain
    result = provenance_edges(str(root), "f" * 32)
    assert result.artifact_type is None
    assert result.original_name is None
    assert result.edges == []
    assert result.truncated is False


def test_initialized_empty_table_is_empty(tmp_path: Path) -> None:
    inspection_store(tmp_path)
    result = provenance_edges(str(tmp_path), "a" * 32)
    assert result.artifact_type is None
    assert result.original_name is None
    assert result.edges == []
    assert result.truncated is False


def test_unregistered_artifact_type_degrades_original_name_to_none(
    chain: tuple[Path, list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    from artisan.schemas.artifact.types import ArtifactTypes

    root, (_, _, c, d) = chain
    # Pretend "csv" is not registered in this process — provenance_edges must
    # still populate artifact_type from artifact_index without raising.
    monkeypatch.setattr(
        ArtifactTypes,
        "_registry",
        {k: v for k, v in ArtifactTypes._registry.items() if k != "csv"},
    )
    result = provenance_edges(str(root), d, direction="backward", depth=1)
    assert result.artifact_type == "csv"
    assert result.original_name is None
    assert result.edges == [
        {
            "source_artifact_id": c,
            "source_artifact_type": "csv",
            "source_original_name": None,
            "target_artifact_id": d,
            "target_artifact_type": "csv",
            "target_original_name": None,
        }
    ]
