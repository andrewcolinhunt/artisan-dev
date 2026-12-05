"""Share endpoint workspace setup."""

from __future__ import annotations

import tempfile
from collections.abc import Callable
from typing import Any

import pytest


@pytest.fixture
def capture_tempdirs(monkeypatch: pytest.MonkeyPatch) -> Callable[[], list[str]]:
    """Install a temporary-directory spy at the test's chosen call boundary."""

    def capture() -> list[str]:
        created: list[str] = []
        real = tempfile.mkdtemp

        def spy(*args: Any, **kwargs: Any) -> str:
            path = real(*args, **kwargs)
            created.append(path)
            return path

        monkeypatch.setattr(tempfile, "mkdtemp", spy)
        return created

    return capture
