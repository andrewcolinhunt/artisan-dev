"""Tests for enums.py"""

from __future__ import annotations

from artisan.schemas.enums import (
    FailurePolicy,
    GroupByStrategy,
    TablePath,
)


class TestGroupByStrategy:
    """Tests for GroupByStrategy enum."""

    def test_strategies_defined(self):
        """Verify all grouping strategies are present."""
        assert GroupByStrategy.ANCESTOR_DESCENDANT.value == "ancestor_descendant"
        assert GroupByStrategy.COMMON_ANCESTOR.value == "common_ancestor"
        assert GroupByStrategy.CROSS_PRODUCT.value == "cross_product"
        assert GroupByStrategy.ZIP.value == "zip"
        assert GroupByStrategy.NAME.value == "name"

    def test_enum_count(self):
        """Ensure exactly 5 strategies."""
        assert len(GroupByStrategy) == 5


class TestTablePath:
    """Tests for framework table paths."""

    def test_tables_defined(self):
        """Verify all framework Delta Lake table paths."""
        assert TablePath.ARTIFACT_INDEX == "artifacts/index"
        assert TablePath.ARTIFACT_LOCATIONS == "artifacts/locations"
        assert TablePath.PROVENANCE_EDGES == "provenance/edges"
        assert TablePath.PROVENANCE_OCCURRENCES == "provenance/occurrences"
        assert TablePath.PROVENANCE_CONTEXT == "provenance/context"
        assert TablePath.UNITS == "orchestration/units"
        assert TablePath.STEPS == "orchestration/steps"

    def test_enum_count(self):
        """Ensure exactly 7 framework tables."""
        assert len(TablePath) == 7

    def test_steps_value(self):
        """Test STEPS enum value."""
        assert TablePath.STEPS == "orchestration/steps"


class TestFailurePolicy:
    """Tests for FailurePolicy enum."""

    def test_valid_values(self):
        """Test that FailurePolicy enum has expected members."""
        assert FailurePolicy.CONTINUE.value == "continue"
        assert FailurePolicy.FAIL_FAST.value == "fail_fast"
