"""Tiny explicit Python tool; the canonical tool recipe includes packaging."""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Callable
from pathlib import Path


def command(kernel: Callable[[], dict[str, object]]) -> None:
    import packaging

    source, target, role, mode, gpu = sys.argv[1:]
    data = json.loads(Path(source).read_text())
    original = int(data["input"])
    if mode == "fail" and original == 1:
        raise SystemExit(7)
    if gpu == "true":
        data.setdefault("gpu", []).append(kernel())
        data["value"] = 42
    else:
        data["value"] = data["value"] + 1 if role == "a" else data["value"] * 2
    data.setdefault("tools", []).append(
        {
            "role": role,
            "python": sys.executable,
            "packaging": packaging.__version__,
            "activation": os.environ.get("PROBE_ACTIVATION"),
        }
    )
    Path(target).write_text(json.dumps(data))
