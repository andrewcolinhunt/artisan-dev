"""Bounded local tool-output log reader independent of store recording."""

from __future__ import annotations

import os
from collections import deque

_MAX_TOOL_OUTPUT_CHARS = 500_000


def _read_tool_output(log_path: str | None) -> str | None:
    """Read up to the last 500K log characters, or None if absent or unreadable."""
    if log_path is None or not os.path.exists(log_path):
        return None
    try:
        with open(log_path, errors="replace") as f:
            chunks: deque[str] = deque()
            retained = 0
            truncated = False
            while chunk := f.read(64 * 1024):
                chunks.append(chunk)
                retained += len(chunk)
                while retained > _MAX_TOOL_OUTPUT_CHARS:
                    excess = retained - _MAX_TOOL_OUTPUT_CHARS
                    first = chunks.popleft()
                    removed = min(excess, len(first))
                    if removed < len(first):
                        chunks.appendleft(first[removed:])
                    retained -= removed
                    truncated = True
    except OSError:
        return None
    content = "".join(chunks)
    return "[truncated]\n" + content if truncated else content
