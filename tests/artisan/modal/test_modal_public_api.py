"""Public Modal facade exports and offline test credential isolation."""

from __future__ import annotations

import os
from dataclasses import is_dataclass
from pathlib import Path

from artisan import modal
from artisan.modal import ModalSoftware
from artisan.modal.software import ModalSoftware as InternalModalSoftware


def test_public_facade_exposes_records_without_internal_owners_or_observations() -> (
    None
):
    assert ModalSoftware is InternalModalSoftware
    assert is_dataclass(ModalSoftware)
    assert ModalSoftware.__dataclass_params__.frozen
    for hidden in (
        "CallObservation",
        "ModalPackOwner",
        "ModalGroupOwner",
        "ModalUnitOwner",
        "modal_owner_observations",
    ):
        assert hidden not in modal.__all__
        assert not hasattr(modal, hidden)


def test_offline_modal_tests_isolate_live_credentials() -> None:
    assert "MODAL_TOKEN_ID" not in os.environ
    assert "MODAL_TOKEN_SECRET" not in os.environ
    assert "MODAL_PROFILE" not in os.environ
    config_path = os.environ.get("MODAL_CONFIG_PATH")
    assert config_path is not None
    assert not Path(config_path).exists()
