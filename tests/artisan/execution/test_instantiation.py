"""Tests for execution/inputs/instantiation.py."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from artisan.execution.inputs.instantiation import hydrate_associated
from artisan.schemas.artifact.metric import MetricArtifact
from artisan.schemas.execution.replay import ReplayAssociation
from artisan.schemas.specs.input_spec import InputSpec


@pytest.mark.parametrize("recorded", [None, []])
def test_associations_require_capture_even_when_no_artifacts_exist(recorded) -> None:
    store = MagicMock()
    with pytest.raises(ValueError, match="complete frozen"):
        hydrate_associated(
            {"primary": ["a" * 32]},
            store,
            {"primary": InputSpec(with_associated=("metric",))},
            recorded,
        )
    store.get_associated.assert_not_called()
    store.get_artifacts_by_type.assert_not_called()


def test_missing_captured_association_fails_without_rediscovery() -> None:
    store = MagicMock()
    store.get_artifacts_by_type.return_value = {}
    with pytest.raises(ValueError, match="missing"):
        hydrate_associated(
            {"primary": ["a" * 32]},
            store,
            {"primary": InputSpec(with_associated=("metric",))},
            [
                ReplayAssociation(
                    primary_id="a" * 32, artifact_type="metric", artifact_ids=["b" * 32]
                )
            ],
        )
    store.get_associated.assert_not_called()


def test_hydrate_associated_preserves_recorded_order_and_empty_membership() -> None:
    first = MetricArtifact.draft({"value": 1}, "first.json").finalize()
    second = MetricArtifact.draft({"value": 2}, "second.json").finalize()
    assert first.artifact_id is not None
    assert second.artifact_id is not None
    store = MagicMock()
    store.get_artifacts_by_type.return_value = {
        first.artifact_id: first,
        second.artifact_id: second,
    }
    associated = hydrate_associated(
        {"primary": ["a" * 32, "b" * 32, "a" * 32]},
        store,
        {"primary": InputSpec(with_associated=("metric",))},
        [
            ReplayAssociation(
                primary_id="a" * 32,
                artifact_type="metric",
                artifact_ids=[second.artifact_id, first.artifact_id],
            ),
            ReplayAssociation(
                primary_id="b" * 32, artifact_type="metric", artifact_ids=[]
            ),
        ],
    )
    assert associated == {
        ("a" * 32, "metric"): [second, first],
        ("b" * 32, "metric"): [],
    }
    store.get_artifacts_by_type.assert_called_once_with(
        sorted([first.artifact_id, second.artifact_id]), "metric"
    )
    store.get_associated.assert_not_called()
