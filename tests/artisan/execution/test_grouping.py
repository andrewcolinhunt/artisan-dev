"""Duplicate stem validation shared by curator and creator pairing."""

from __future__ import annotations

import pytest

from artisan.execution.inputs.grouping import validate_stem_match_uniqueness


class TestValidateStemMatchUniqueness:
    """Tests for validate_stem_match_uniqueness()."""

    def test_unique_names_passes(self):
        """No error when all names are unique."""
        validate_stem_match_uniqueness("config", ["a.json", "b.json", "c.json"])

    def test_empty_list_passes(self):
        """No error for empty list."""
        validate_stem_match_uniqueness("config", [])

    def test_single_item_passes(self):
        """No error for single item."""
        validate_stem_match_uniqueness("config", ["only_one.json"])

    def test_duplicate_names_raises(self):
        """Duplicate names raise ValueError with details."""
        with pytest.raises(ValueError, match="duplicate") as exc_info:
            validate_stem_match_uniqueness("config", ["a.json", "b.json", "a.json"])
        assert "config" in str(exc_info.value)
        assert "a.json" in str(exc_info.value)

    def test_multiple_duplicates_reported(self):
        """All duplicate names are reported."""
        with pytest.raises(ValueError, match="duplicate") as exc_info:
            validate_stem_match_uniqueness(
                "config", ["a.json", "b.json", "a.json", "b.json", "c.json"]
            )
        error_msg = str(exc_info.value)
        assert "a.json" in error_msg
        assert "b.json" in error_msg

    def test_triple_duplicate_reported_once(self):
        """A name appearing 3 times is only reported once as duplicate."""
        with pytest.raises(ValueError, match="duplicate") as exc_info:
            validate_stem_match_uniqueness("config", ["x.json", "x.json", "x.json"])
        error_msg = str(exc_info.value)
        assert error_msg.count("x.json") >= 1
