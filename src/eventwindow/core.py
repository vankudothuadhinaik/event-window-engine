"""Event-time tumbling windows with watermarks and JSON checkpoints."""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

CHECKPOINT_VERSION = 1


class EventValidationError(ValueError):
    """An input row does not satisfy the event contract."""


@dataclass(frozen=True)
class EngineConfig:
    window_seconds: int = 60
    out_of_order_seconds: int = 20
    allowed_lateness_seconds: int = 15

    def __post_init__(self) -> None:
        durations = (
            self.window_seconds,
            self.out_of_order_seconds,
            self.allowed_lateness_seconds,
        )
        if any(type(value) is not int for value in durations):
            raise ValueError("window and lateness durations must be integers")
        if self.window_seconds < 1:
            raise ValueError("window_seconds must be positive")
        if self.out_of_order_seconds < 0 or self.allowed_lateness_seconds < 0:
            raise ValueError("lateness durations must be non-negative")


@dataclass(frozen=True)
class Event:
    event_id: str
    key: str
    event_time: datetime
    value: Decimal

    @classmethod
    def from_mapping(cls, row: dict[str, Any]) -> Event:
        event_id = row.get("event_id")
        key = row.get("key")
        raw_time = row.get("event_time")
        raw_value = row.get("value")
        if not isinstance(event_id, str) or not event_id.strip():
            raise EventValidationError("event_id must be a non-empty string")
        if not isinstance(key, str) or not key.strip():
            raise EventValidationError("key must be a non-empty string")
        if not isinstance(raw_time, str):
            raise EventValidationError("event_time must be an ISO-8601 timestamp")
        try:
            event_time = datetime.fromisoformat(raw_time.replace("Z", "+00:00"))
        except ValueError as error:
            raise EventValidationError("event_time must be an ISO-8601 timestamp") from error
        if event_time.tzinfo is None or event_time.utcoffset() is None:
            raise EventValidationError("event_time must include a timezone")
        if isinstance(raw_value, bool) or not isinstance(raw_value, (int, float, Decimal)):
            raise EventValidationError("value must be a JSON number")
        try:
            value = Decimal(str(raw_value))
        except (InvalidOperation, ValueError):
            raise EventValidationError("value must be numeric") from None
        if not value.is_finite():
            raise EventValidationError("value must be finite")
        return cls(event_id.strip(), key.strip(), event_time.astimezone(UTC), value)

    def fingerprint(self) -> str:
        payload = json.dumps(
            {
                "event_id": self.event_id,
                "key": self.key,
                "event_time": self.event_time.isoformat(),
                "value": str(self.value),
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def to_dict(self) -> dict[str, str]:
        return {
            "event_id": self.event_id,
            "key": self.key,
            "event_time": self.event_time.isoformat().replace("+00:00", "Z"),
            "value": str(self.value),
        }


class EventTimeEngine:
    """Aggregate numeric events into keyed tumbling event-time windows."""

    def __init__(self, config: EngineConfig | None = None) -> None:
        self.config = config or EngineConfig()
        self.next_line = 0
        self.input_records = 0
        self.accepted_events = 0
        self.duplicate_events = 0
        self.late_events = 0
        self.late_accepted_events = 0
        self.rejected_records: list[dict[str, Any]] = []
        self.late_records: list[dict[str, Any]] = []
        self.seen_events: dict[str, str] = {}
        self.max_event_time: datetime | None = None
        self.pending: dict[str, dict[str, Any]] = {}
        self.completed: list[dict[str, Any]] = []

    @property
    def watermark(self) -> datetime | None:
        if self.max_event_time is None:
            return None
        return self.max_event_time - timedelta(seconds=self.config.out_of_order_seconds)

    def reject(self, line_number: int, row: Any, reason: str) -> None:
        self.input_records += 1
        self.next_line = max(self.next_line, line_number)
        self.rejected_records.append({"line": line_number, "reason": reason, "record": row})

    def process(self, line_number: int, row: dict[str, Any]) -> None:
        self.input_records += 1
        self.next_line = max(self.next_line, line_number)
        try:
            event = Event.from_mapping(row)
        except EventValidationError as error:
            self.rejected_records.append({"line": line_number, "reason": str(error), "record": row})
            return

        fingerprint = event.fingerprint()
        previous = self.seen_events.get(event.event_id)
        if previous is not None:
            if previous == fingerprint:
                self.duplicate_events += 1
            else:
                self.rejected_records.append(
                    {
                        "line": line_number,
                        "reason": "conflicting_event_id",
                        "record": row,
                    }
                )
            return
        self.seen_events[event.event_id] = fingerprint

        if self.max_event_time is None or event.event_time > self.max_event_time:
            self.max_event_time = event.event_time
        current_watermark = self.watermark
        window_start = self._window_start(event.event_time)
        window_end = window_start + self.config.window_seconds
        window_key = self._window_key(event.key, window_start)
        finalization_time = datetime.fromtimestamp(
            window_end + self.config.allowed_lateness_seconds, tz=UTC
        )

        if current_watermark is not None and current_watermark >= finalization_time:
            self.late_events += 1
            self.late_records.append(
                {"line": line_number, "reason": "window_finalized", "event": event.to_dict()}
            )
        else:
            if current_watermark is not None and event.event_time < current_watermark:
                self.late_accepted_events += 1
            window = self.pending.setdefault(
                window_key,
                {
                    "key": event.key,
                    "window_start": window_start,
                    "window_end": window_end,
                    "count": 0,
                    "total": "0",
                },
            )
            window["count"] += 1
            window["total"] = str(Decimal(window["total"]) + event.value)
            self.accepted_events += 1

        self._close_ready_windows(current_watermark)

    def finish(self) -> None:
        """Close every remaining window at end-of-input."""
        for key in sorted(self.pending):
            window = self.pending[key]
            self.completed.append(self._result(window))
        self.pending.clear()
        self.completed.sort(key=lambda row: (row["window_start"], row["key"]))

    def summary(self) -> dict[str, int | str | None]:
        return {
            "input_records": self.input_records,
            "accepted_events": self.accepted_events,
            "duplicate_events": self.duplicate_events,
            "late_events": self.late_events,
            "late_accepted_events": self.late_accepted_events,
            "rejected_records": len(self.rejected_records),
            "completed_windows": len(self.completed),
            "watermark": self._format_time(self.watermark),
        }

    def to_state(self, source_digest: str) -> dict[str, Any]:
        return {
            "checkpoint_version": CHECKPOINT_VERSION,
            "source_digest": source_digest,
            "config": asdict(self.config),
            "next_line": self.next_line,
            "input_records": self.input_records,
            "accepted_events": self.accepted_events,
            "duplicate_events": self.duplicate_events,
            "late_events": self.late_events,
            "late_accepted_events": self.late_accepted_events,
            "rejected_records": self.rejected_records,
            "late_records": self.late_records,
            "seen_events": self.seen_events,
            "max_event_time": self._format_time(self.max_event_time),
            "pending": self.pending,
            "completed": self.completed,
        }

    @classmethod
    def from_state(
        cls, state: dict[str, Any], config: EngineConfig, source_digest: str
    ) -> EventTimeEngine:
        if state.get("checkpoint_version") != CHECKPOINT_VERSION:
            raise ValueError("unsupported checkpoint version")
        if state.get("source_digest") != source_digest:
            raise ValueError("checkpoint belongs to a different input file")
        if state.get("config") != asdict(config):
            raise ValueError("checkpoint config does not match the requested config")
        engine = cls(config)
        for name in (
            "next_line",
            "input_records",
            "accepted_events",
            "duplicate_events",
            "late_events",
            "late_accepted_events",
            "rejected_records",
            "late_records",
            "seen_events",
            "pending",
            "completed",
        ):
            setattr(engine, name, state[name])
        maximum = state["max_event_time"]
        engine.max_event_time = (
            datetime.fromisoformat(maximum.replace("Z", "+00:00")) if maximum is not None else None
        )
        return engine

    def _window_start(self, event_time: datetime) -> int:
        epoch_seconds = event_time.timestamp()
        return math.floor(epoch_seconds / self.config.window_seconds) * (self.config.window_seconds)

    @staticmethod
    def _window_key(key: str, start: int) -> str:
        return json.dumps([key, start], separators=(",", ":"))

    def _close_ready_windows(self, watermark: datetime | None) -> None:
        if watermark is None:
            return
        ready = []
        for key, window in self.pending.items():
            closes_at = datetime.fromtimestamp(
                window["window_end"] + self.config.allowed_lateness_seconds,
                tz=UTC,
            )
            if watermark >= closes_at:
                ready.append(key)
        for key in sorted(ready):
            self.completed.append(self._result(self.pending.pop(key)))
        self.completed.sort(key=lambda row: (row["window_start"], row["key"]))

    @staticmethod
    def _result(window: dict[str, Any]) -> dict[str, Any]:
        return {
            "key": window["key"],
            "window_start": datetime.fromtimestamp(window["window_start"], tz=UTC)
            .isoformat()
            .replace("+00:00", "Z"),
            "window_end": datetime.fromtimestamp(window["window_end"], tz=UTC)
            .isoformat()
            .replace("+00:00", "Z"),
            "count": window["count"],
            "total": window["total"],
        }

    @staticmethod
    def _format_time(value: datetime | None) -> str | None:
        if value is None:
            return None
        return value.isoformat().replace("+00:00", "Z")
