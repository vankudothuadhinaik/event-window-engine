"""Run the engine over JSON Lines text held in memory.

This mirrors the row handling in ``eventwindow.cli`` (without files or checkpoints) and also
records what happened to each input line. The browser demo in ``site/`` uses it; a test keeps it
consistent with the command-line output.
"""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

from eventwindow.core import EngineConfig, EventTimeEngine


def run_text(text: str, config: EngineConfig | None = None) -> dict[str, Any]:
    """Process newline-delimited JSON and return results plus a per-line trace."""
    engine = EventTimeEngine(config)
    trace: list[dict[str, Any]] = []
    for line_number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            engine.next_line = line_number
            continue
        before = (
            engine.accepted_events,
            engine.duplicate_events,
            engine.late_events,
            len(engine.rejected_records),
            engine.late_accepted_events,
        )
        try:
            row = json.loads(line, parse_float=Decimal, parse_int=Decimal)
            if not isinstance(row, dict):
                engine.reject(line_number, row, "record must be a JSON object")
            else:
                engine.process(line_number, row)
        except json.JSONDecodeError:
            engine.reject(line_number, {"raw": line}, "invalid JSON")
        except RecursionError:
            engine.reject(line_number, {"raw": line}, "JSON nesting is too deep")
        trace.append(
            {
                "line": line_number,
                "status": _status(engine, before),
                "watermark": engine._format_time(engine.watermark),
            }
        )
    engine.finish()
    return {
        "windows": _safe(engine.completed),
        "late_events": _safe(engine.late_records),
        "rejected_records": _safe(engine.rejected_records),
        "summary": engine.summary(),
        "trace": trace,
    }


def _status(engine: EventTimeEngine, before: tuple[int, int, int, int, int]) -> str:
    if len(engine.rejected_records) > before[3]:
        return "rejected"
    if engine.duplicate_events > before[1]:
        return "duplicate"
    if engine.late_events > before[2]:
        return "too late"
    if engine.late_accepted_events > before[4]:
        return "accepted (late, within grace)"
    return "accepted"


def _safe(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dict):
        return {key: _safe(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_safe(item) for item in value]
    return value
