"""What a store showed at one moment, named by one number."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field

from artisan.schemas.execution.assignment import ContentDigest


class StoreView(BaseModel):
    """Every commit and step row up to one number in the store's sequence.

    What completes after a view was taken gets a higher number, so the view never
    grows. The digest makes a commit or step row that is missing, changed or added
    later an error.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    sequence: int = Field(ge=0, strict=True)
    digest: ContentDigest
