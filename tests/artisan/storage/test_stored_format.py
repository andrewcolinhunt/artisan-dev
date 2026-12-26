"""A change to what a store holds must come with a new store version."""

from __future__ import annotations

from fixtures.stored_format import STORED_MODELS, stored_format_digest, stored_tables
from pydantic import BaseModel, Field, create_model

from artisan.storage.core.store_format import STORE_FORMAT_DIGEST
from artisan.storage.io.retained_plan import RetainedCommitPlan


def test_stored_format_matches_its_recorded_digest() -> None:
    digest = stored_format_digest()
    assert digest == STORE_FORMAT_DIGEST, (
        "The shape of a stored model or table changed, so earlier stores no longer "
        "match this code. Raise STORE_VERSION, set STORE_FORMAT_DIGEST to "
        f"{digest!r}, and rebuild the saved store."
    )


def test_digest_covers_each_model_field_and_table_column() -> None:
    changed = create_model(
        "RetainedCommitPlan", __base__=RetainedCommitPlan, extra_field=(int, 0)
    )
    models = [changed if item is RetainedCommitPlan else item for item in STORED_MODELS]
    assert stored_format_digest(models) != stored_format_digest()

    tables = stored_tables()
    tables["orchestration/steps"]["step_number"] = "Int64"
    assert stored_format_digest(tables=tables) != stored_format_digest()


def test_digest_ignores_documentation() -> None:
    class Plain(BaseModel):
        title: str

    class Documented(BaseModel):
        """Only the wording differs."""

        title: str = Field(description="A stored name.")

    Documented.__name__ = "Plain"
    assert stored_format_digest([Plain]) == stored_format_digest([Documented])
