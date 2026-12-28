"""Worker serialization limits row groups and reads bounded log chunks."""

from __future__ import annotations

import builtins

from artisan.execution.recording import tool_output


def test_tool_output_reads_chunks_and_preserves_unicode_tail(tmp_path, monkeypatch):
    path = tmp_path / "tool.log"
    text = "é🙂line\n" * 100_000
    path.write_text(text)
    calls = []
    real_open = builtins.open

    class Reader:
        def __init__(self, *args, **kwargs):
            self.stream = real_open(*args, **kwargs)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.stream.close()

        def read(self, size=-1):
            assert 0 < size <= 64 * 1024
            calls.append(size)
            return self.stream.read(size)

    monkeypatch.setattr(tool_output, "open", Reader, raising=False)
    result = tool_output._read_tool_output(str(path))
    assert result == "[truncated]\n" + text[-500_000:]
    assert len(calls) > 1
