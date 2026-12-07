"""Public Modal diagnostics preserve immutable snapshots and ownership authority."""

from __future__ import annotations

import json
from dataclasses import is_dataclass
from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import pytest
from pydantic import ValidationError

from artisan import modal
from artisan.modal import CallObservation, ModalSoftware, modal_owner_observations
from artisan.modal.software import ModalSoftware as InternalModalSoftware
from artisan.modal.unit_owner import ModalGroupOwner, ModalUnitOwner
from artisan.orchestration.runner_api import (
    AssignmentDispatch,
    InertCallResult,
    OwnershipState,
)


def _group_owner(
    tmp_path: Path, *, runtime_env: dict[str, str] | None = None
) -> ModalGroupOwner:
    dispatch = AssignmentDispatch(
        admissions_root=tmp_path / "admissions",
        files_root=tmp_path / "files",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
        runtime_env=runtime_env or {},
    )
    return ModalGroupOwner((Mock(), Mock()), Mock(), dispatch, Mock())


def test_public_facade_exposes_records_without_mutable_owner() -> None:
    assert ModalSoftware is InternalModalSoftware
    assert is_dataclass(ModalSoftware)
    assert ModalSoftware.__dataclass_params__.frozen
    assert CallObservation.model_config["frozen"]
    for hidden in ("ModalPackOwner", "ModalGroupOwner", "ModalUnitOwner"):
        assert hidden not in modal.__all__
        assert not hasattr(modal, hidden)


def test_modal_owner_observations_rejects_foreign_owner() -> None:
    class ForeignOwner:
        def ownership_state(self) -> OwnershipState:
            return OwnershipState.CLOSED

        def request_close(self, deadline: float) -> None:
            msg = f"Inspection must not request closure (deadline={deadline})"
            raise AssertionError(msg)

        @property
        def observations(self) -> tuple[CallObservation, ...]:
            msg = "Inspection must not trust foreign observations"
            raise AssertionError(msg)

    with pytest.raises(TypeError, match="Expected a Modal worker owner"):
        modal_owner_observations(ForeignOwner())


def test_modal_owner_observations_returns_immutable_bounded_snapshot(
    tmp_path: Path,
) -> None:
    group = _group_owner(tmp_path)
    owner: ModalUnitOwner = group.units[0]
    assert modal_owner_observations(owner) == ()
    assert modal_owner_observations(group) == ()
    owner._observe("start")
    snapshot = modal_owner_observations(owner)
    assert isinstance(snapshot, tuple)
    assert len(snapshot) == 1
    assert isinstance(snapshot[0], CallObservation)
    with pytest.raises(ValidationError, match="frozen"):
        snapshot[0].phase = "complete"
    for _ in range(100):
        owner._observe("failed", error=ValueError("x" * 2000))
    current = modal_owner_observations(owner)
    assert len(snapshot) == 1
    assert snapshot[0].phase == "start"
    assert len(current) == 64
    assert [event.sequence for event in current] == list(range(64))
    assert all(len(event.message) == 1024 for event in current[1:])
    assert {event.owner_id for event in current} == {snapshot[0].owner_id}
    group._function.spawn.assert_not_called()


def test_modal_owner_observations_preserves_redaction_and_call_identity(
    tmp_path: Path,
) -> None:
    secret = "quoted ' value \\ token"
    group = _group_owner(tmp_path, runtime_env={"SECRET": secret})
    owner = group.units[0]
    owner._set_call_id("fc-example123")
    owner._observe(
        "failed",
        error=ValueError(
            f"failure {secret} escaped {json.dumps(secret)} "
            "https://user:uri-secret@example.test/path?token=capability"
        ),
    )
    snapshot = modal_owner_observations(owner)
    assert snapshot[0].call_id == "fc-example123"
    assert snapshot[0].error_type == "ValueError"
    encoded = snapshot[0].model_dump_json()
    assert not any(
        value in encoded for value in (secret, "quoted", "uri-secret", "capability")
    )


def test_modal_owner_observations_does_not_establish_worker_closure(
    tmp_path: Path,
) -> None:
    group = _group_owner(tmp_path)
    owner = group.units[0]
    owner._observe(
        "core_result",
        outcome=InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=b"opaque reply",
            error=None,
            retained_working=False,
            cancelled=False,
        ),
    )
    assert modal_owner_observations(owner)[0].core_ownership == OwnershipState.CLOSED
    assert owner.ownership_state() == OwnershipState.PENDING


def test_offline_modal_tests_isolate_live_credentials() -> None:
    import os

    assert "MODAL_TOKEN_ID" not in os.environ
    assert "MODAL_TOKEN_SECRET" not in os.environ
    assert "MODAL_PROFILE" not in os.environ
    config_path = os.environ.get("MODAL_CONFIG_PATH")
    assert config_path is not None
    assert not Path(config_path).exists()
