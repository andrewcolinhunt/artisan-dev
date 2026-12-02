"""Terminal and notebook renderers for a manager's run display."""

from __future__ import annotations

import os
import sys
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, field
from html import escape
from threading import Event, RLock, Thread
from typing import Protocol
from weakref import WeakSet

from rich.console import Console
from rich.live import Live
from rich.text import Text

from artisan.orchestration._display_failures import FailureSummary

_LOCK = RLock()
_TERMINALS: WeakSet[RunOutput] = WeakSet()


@dataclass(frozen=True)
class StepRow:
    number: int
    name: str
    status: str
    elapsed: str = ""
    detail: str = ""
    failures: FailureSummary = field(default_factory=FailureSummary)

    def cells(self) -> tuple[str, ...]:
        return str(self.number), self.name, self.status, self.elapsed, self.detail

    def text(self, width: int = 100) -> str:
        number, name, status, elapsed, detail = self.cells()
        lines = [f"Step {number}  {name}  {status}  {elapsed}  {detail}".rstrip()]
        failures = self.failures
        if failures.step_error:
            lines.append(f"        {failures.step_error}")
        if example := failures.single_example:
            lines.append(f"        {example}")
        elif failures.rows:
            cause_width = max(
                len("Cause"), *(len(cause) for _, cause, _ in failures.rows)
            )
            side_by_side = (
                26
                + cause_width
                + max(
                    len("Example input"),
                    *(len(sample) for _, _, sample in failures.rows),
                )
                <= width
            )
            if side_by_side:
                lines.append(
                    f"        Failed units   {'Cause':<{cause_width}}   Example input"
                )
                for count, cause, sample in failures.rows:
                    lines.append(
                        f"        {count:>12,}   {cause:<{cause_width}}   {sample}"
                    )
            else:
                for count, cause, sample in failures.rows:
                    lines.extend(
                        (f"        {count:,} failed · {sample}", f"          {cause}")
                    )
        lines.extend(
            f"        {item}" for item in (failures.remainder, failures.pointer) if item
        )
        return "\n".join(lines)


def _table(headers: tuple[str, ...], rows: list[tuple[str, ...]]) -> str:
    head = "".join(f"<th>{escape(cell)}</th>" for cell in headers)
    body = "".join(
        "<tr>" + "".join(f"<td>{escape(cell)}</td>" for cell in row) + "</tr>"
        for row in rows
    )
    return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"


class _NotebookDisplay(Protocol):
    def update(self, bundle: dict[str, str], *, raw: bool) -> None: ...


class RunOutput:
    """Own one notebook display ID or a transient terminal line."""

    def __init__(self, name: str, run_id: str, console: Console) -> None:
        self.name = name
        self.run_id = run_id
        self.console = console
        self._opened = False
        self._closed = False
        self._label = False
        self._terminal = False
        self._live: Live | None = None
        self._handle: _NotebookDisplay | None = None
        self._rows: dict[int, StepRow] = {}
        self._current: Callable[[], StepRow] | None = None
        self._ticker: Event | None = None

    def open(self) -> None:
        with _LOCK:
            if self._opened:
                return
            self._opened = True
            with suppress(Exception):
                ipython = sys.modules.get("IPython")
                if (
                    ipython is not None
                    and getattr(ipython.get_ipython(), "kernel", None) is not None
                ):
                    from IPython.display import display

                    publish: Callable[..., _NotebookDisplay | None] = display
                    self._handle = publish(self._bundle(), raw=True, display_id=True)
                    if self._handle is not None:
                        return
            self._terminal = (
                self.console.is_terminal
                and not self.console.is_dumb_terminal
                and not os.environ.get("CI")
            )
            peers = [p for p in _TERMINALS if p.console.file is self.console.file]
            _TERMINALS.add(self)
            if peers:
                for peer in [self, *peers]:
                    peer._plain_overlapping()
            self._print(f"Pipeline  {self.name}")

    def _plain_overlapping(self) -> None:
        self._terminal = False
        self._label = True
        self._stop_live()
        if self._current:
            self._print(self._current().text())

    def _print(self, message: str) -> None:
        if self._label:
            message = f"[{self.run_id}] {message}"
        if self.console.is_jupyter:
            self.console.file.write(message + "\n")
            self.console.file.flush()
        else:
            self.console.print(Text(message), highlight=False, soft_wrap=True)

    def _bundle(self, footer: str = "") -> dict[str, str]:
        rows = dict(self._rows)
        if self._current:
            current = self._current()
            rows[current.number] = current
        ordered = sorted(rows.values(), key=lambda row: row.number)
        headline, _, totals = footer.partition("\n")
        html = [f"<strong>{escape(headline or f'Pipeline {self.name}')}</strong>"]
        if ordered:
            html.append(
                _table(
                    ("Step", "Name", "Outcome", "Elapsed", "Result"),
                    [r.cells() for r in ordered],
                )
            )
        for row in ordered:
            failures = row.failures
            if failures != FailureSummary():
                html.append(
                    f"<p><strong>{escape(row.name)} — failure details</strong></p>"
                )
                if failures.step_error:
                    html.append(f"<p>{escape(failures.step_error)}</p>")
                if example := failures.single_example:
                    html.append(f"<p>{escape(example)}</p>")
                elif failures.rows:
                    html.append(
                        _table(
                            ("Failed units", "Cause", "Example input"),
                            [
                                (f"{n:,}", cause, sample)
                                for n, cause, sample in failures.rows
                            ],
                        )
                    )
                html.extend(
                    f"<p>{escape(s)}</p>"
                    for s in (failures.remainder, failures.pointer)
                    if s
                )
        if totals:
            html.append(f"<p>{escape(totals)}</p>")
        plain = "\n".join(
            filter(
                None, [f"Pipeline  {self.name}", *(r.text() for r in ordered), footer]
            )
        )
        return {"text/plain": plain, "text/html": "".join(html)}

    def _update(self, footer: str = "") -> None:
        if self._handle is not None:
            try:
                self._handle.update(self._bundle(footer), raw=True)
            except Exception:
                self._handle = None
                self._print(self._bundle(footer)["text/plain"])
        elif self._live is not None and self._current:
            self._live.update(Text(self._current().text()), refresh=True)

    def start(self, current: Callable[[], StepRow]) -> None:
        with _LOCK:
            if self._closed:
                return
            self._current = current
            self._stop_live()
            if self._terminal:
                self._live = Live(
                    Text(current().text()),
                    console=self.console,
                    auto_refresh=False,
                    transient=True,
                    redirect_stdout=False,
                    redirect_stderr=False,
                )
                self._live.start(refresh=True)
            if self._handle is not None or self._live:
                self._update()
                self._ticker = Event()
                Thread(target=self._refresh, args=(self._ticker,), daemon=True).start()
            else:
                self._print(current().text())

    def _refresh(self, stop: Event) -> None:
        while not stop.wait(0.25):
            with _LOCK:
                if stop.is_set():
                    return
                with suppress(Exception):
                    self._update()

    def notice(self, message: str) -> None:
        with _LOCK:
            if self._closed:
                return
            if self._live or self._handle is not None:
                self._update()
            else:
                self._print(message)

    def settled(self, row: StepRow) -> None:
        with _LOCK:
            if self._closed:
                return
            if self._current and self._current().number == row.number:
                self._stop_live()
                self._current = None
            if self._handle is not None:
                self._rows[row.number] = row
                self._update()
            else:
                self._print(row.text(self.console.width))

    def close(self, footer: str = "") -> None:
        with _LOCK:
            if self._closed and not footer:
                return
            self._closed = True
            self._stop_live()
            self._current = None
            if self._handle is not None:
                self._update(footer)
            elif footer:
                self._print(footer)
            _TERMINALS.discard(self)

    def _stop_live(self) -> None:
        if self._ticker:
            self._ticker.set()
            self._ticker = None
        if self._live:
            live, self._live = self._live, None
            live.stop()
