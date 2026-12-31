"""Fixed top-down store snapshot passed to a curator unit."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict

from artisan.schemas.execution.store_snapshot import StoreSnapshot


class StoreView(BaseModel):
    """Pinned top-down Delta versions showing the store as admitted to a curator."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    snapshot: StoreSnapshot
