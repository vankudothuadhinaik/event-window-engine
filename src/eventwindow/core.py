"""Event-time tumbling windows with watermarks and JSON checkpoints."""

from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation, localcontext
from typing import Any

CHECKPOINT_VERSION = 2
MAX_TIMEDELTA_SECONDS = timedelta.max.days * 86_400 + timedelta.max.seconds
MAX_VALUE_DIGITS = 38
MAX_VALUE_EXPONENT = 308
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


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
        if (
            any(
                value > MAX_TIMEDELTA_SECONDS
                for value in (
                    self.window_seconds,
                    self.out_of_order_seconds,
                    self.allowed_lateness_seconds,
                )
            )
            or self.window_seconds + self.allowed_lateness_seconds > MAX_TIMEDELTA_SECONDS
        ):
            raise ValueError("durations exceed the supported datetime range")


@dataclass(frozen=True)
class Event:
    event_id: str
    key: str
    event_time: datetime
    value: Decimal

    @classmethod
    def from_mapping(cls, row: dict[str, Any]) -> Event:
        if not isinstance(row, dict):
            raise EventValidationError("record must be a JSON object")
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
            if event_time.tzinfo is None or event_time.utcoffset() is None:
                raise EventValidationError("event_time must include a timezone")
            event_time = event_time.astimezone(UTC)
        except OverflowError as error:
            raise EventValidationError(
                "event_time is outside the supported datetime range"
            ) from error
        except ValueError as error:
            if isinstance(error, EventValidationError):
                raise
            raise EventValidationError("event_time must be an ISO-8601 timestamp") from error
        if isinstance(raw_value, bool) or not isinstance(raw_value, (int, float, Decimal)):
            raise EventValidationError("value must be a JSON number")
        try:
            value = Decimal(str(raw_value))
        except (InvalidOperation, ValueError):
            raise EventValidationError("value must be numeric") from None
        if not value.is_finite():
            raise EventValidationError("value must be finite")
        if (
            len(value.as_tuple().digits) > MAX_VALUE_DIGITS
            or abs(value.as_tuple().exponent) > MAX_VALUE_EXPONENT
        ):
            raise EventValidationError(
                "value must have at most 38 digits and an exponent between -308 and 308"
            )
        return cls(event_id.strip(), key.strip(), event_time.astimezone(UTC), value)

    def fingerprint(self) -> str:
        canonical_value = self._canonical_decimal(self.value)
        payload = json.dumps(
            {
                "event_id": self.event_id,
                "key": self.key,
                "event_time": self.event_time.isoformat(),
                "value": str(canonical_value),
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    @staticmethod
    def _canonical_decimal(value: Decimal) -> str:
        if value == 0:
            return "0"
        with localcontext() as context:
            context.prec = max(1, len(value.as_tuple().digits))
            normalized = value.normalize(context)
        return format(normalized, "f")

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
        self.finished = False

    @property
    def watermark(self) -> datetime | None:
        if self.max_event_time is None:
            return None
        return self.max_event_time - timedelta(seconds=self.config.out_of_order_seconds)

    def reject(self, line_number: int, row: Any, reason: str) -> None:
        self._mark_input_line(line_number)
        self.rejected_records.append({"line": line_number, "reason": reason, "record": row})

    def _mark_input_line(self, line_number: int) -> None:
        if self.finished:
            raise RuntimeError("cannot process input after the engine is finished")
        if type(line_number) is not int or line_number <= self.next_line:
            raise ValueError("input line numbers must be positive and strictly increasing")
        self.input_records += 1
        self.next_line = line_number

    def process(self, line_number: int, row: dict[str, Any]) -> None:
        self._mark_input_line(line_number)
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
        try:
            window_start, window_end, finalization_microseconds = self._window_bounds(
                event.event_time
            )
            candidate_max = max(
                event.event_time,
                self.max_event_time or event.event_time,
            )
            candidate_watermark = candidate_max - timedelta(
                seconds=self.config.out_of_order_seconds
            )
        except OverflowError:
            self.rejected_records.append(
                {
                    "line": line_number,
                    "reason": "event_time cannot fit the configured window range",
                    "record": row,
                }
            )
            return

        current_watermark = candidate_watermark
        window_key = self._window_key(event.key, window_start)
        watermark_microseconds = self._epoch_microseconds(current_watermark)

        if watermark_microseconds >= finalization_microseconds:
            self.seen_events[event.event_id] = fingerprint
            self.max_event_time = candidate_max
            self.late_events += 1
            self.late_records.append(
                {"line": line_number, "reason": "window_finalized", "event": event.to_dict()}
            )
        else:
            self.seen_events[event.event_id] = fingerprint
            self.max_event_time = candidate_max
            if event.event_time < current_watermark:
                self.late_accepted_events += 1
            window = self.pending.setdefault(
                window_key,
                {
                    "key": event.key,
                    "window_start": window_start,
                    "window_end": window_end,
                    "finalization_microseconds": finalization_microseconds,
                    "count": 0,
                    "total": "0",
                },
            )
            new_total = self._add_decimal(Decimal(window["total"]), event.value)
            window["count"] += 1
            window["total"] = Event._canonical_decimal(new_total)
            self.accepted_events += 1

        self._close_ready_windows(current_watermark)

    def finish(self) -> None:
        """Close every remaining window at end-of-input."""
        if self.finished:
            return
        for key in sorted(self.pending):
            window = self.pending[key]
            self.completed.append(self._result(window))
        self.pending.clear()
        self.completed.sort(key=lambda row: (row["window_start"], row["key"]))
        self.finished = True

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
            "finished": self.finished,
            "source_digest": source_digest,
            "config": asdict(self.config),
            "next_line": self.next_line,
            "input_records": self.input_records,
            "accepted_events": self.accepted_events,
            "duplicate_events": self.duplicate_events,
            "late_events": self.late_events,
            "late_accepted_events": self.late_accepted_events,
            "rejected_records": deepcopy(self.rejected_records),
            "late_records": deepcopy(self.late_records),
            "seen_events": deepcopy(self.seen_events),
            "max_event_time": self._format_time(self.max_event_time),
            "pending": deepcopy(self.pending),
            "completed": deepcopy(self.completed),
        }

    @classmethod
    def from_state(
        cls, state: dict[str, Any], config: EngineConfig, source_digest: str
    ) -> EventTimeEngine:
        if not isinstance(state, dict):
            raise ValueError("checkpoint root must be a JSON object")
        required_fields = {
            "checkpoint_version",
            "finished",
            "source_digest",
            "config",
            "next_line",
            "input_records",
            "accepted_events",
            "duplicate_events",
            "late_events",
            "late_accepted_events",
            "rejected_records",
            "late_records",
            "seen_events",
            "max_event_time",
            "pending",
            "completed",
        }
        if not required_fields.issubset(state):
            raise ValueError("checkpoint is missing required fields")
        if (
            type(state.get("checkpoint_version")) is not int
            or state["checkpoint_version"] != CHECKPOINT_VERSION
        ):
            raise ValueError("unsupported checkpoint version")
        if type(state.get("finished")) is not bool:
            raise ValueError("checkpoint finished flag is invalid")
        if state.get("source_digest") != source_digest:
            raise ValueError("checkpoint belongs to a different input file")
        stored_config = state.get("config")
        expected_config = asdict(config)
        if (
            not isinstance(stored_config, dict)
            or any(type(stored_config.get(key)) is not int for key in expected_config)
            or stored_config != expected_config
        ):
            raise ValueError("checkpoint config does not match the requested config")
        integer_fields = (
            "next_line",
            "input_records",
            "accepted_events",
            "duplicate_events",
            "late_events",
            "late_accepted_events",
        )
        list_fields = ("rejected_records", "late_records", "completed")
        if any(type(state.get(name)) is not int or state[name] < 0 for name in integer_fields):
            raise ValueError("checkpoint counters are invalid")
        if any(not isinstance(state.get(name), list) for name in list_fields):
            raise ValueError("checkpoint record collections are invalid")
        if not isinstance(state.get("seen_events"), dict) or not isinstance(
            state.get("pending"), dict
        ):
            raise ValueError("checkpoint state collections are invalid")
        if state["input_records"] != state["accepted_events"] + state["duplicate_events"] + state[
            "late_events"
        ] + len(state["rejected_records"]):
            raise ValueError("checkpoint counters are inconsistent")
        if state["next_line"] < state["input_records"]:
            raise ValueError("checkpoint input position is inconsistent")
        if state["late_accepted_events"] > state["accepted_events"]:
            raise ValueError("checkpoint late-event count is inconsistent")
        if len(state["seen_events"]) != state["accepted_events"] + state["late_events"]:
            raise ValueError("checkpoint event index is inconsistent")
        if any(
            not isinstance(event_id, str)
            or not event_id
            or not isinstance(fingerprint, str)
            or len(fingerprint) != 64
            for event_id, fingerprint in state["seen_events"].items()
        ):
            raise ValueError("checkpoint event index is invalid")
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
            setattr(engine, name, deepcopy(state[name]))
        engine.finished = state["finished"]
        maximum = state["max_event_time"]
        if maximum is not None and not isinstance(maximum, str):
            raise ValueError("checkpoint maximum event time is invalid")
        try:
            engine.max_event_time = (
                datetime.fromisoformat(maximum.replace("Z", "+00:00"))
                if maximum is not None
                else None
            )
        except ValueError as error:
            raise ValueError("checkpoint maximum event time is invalid") from error
        if engine.max_event_time is not None and engine.max_event_time.utcoffset() is None:
            raise ValueError("checkpoint maximum event time must include a timezone")
        if engine.max_event_time is not None:
            try:
                engine.max_event_time - timedelta(seconds=config.out_of_order_seconds)
            except OverflowError as error:
                raise ValueError("checkpoint watermark is outside the supported range") from error
        elif engine.accepted_events + engine.late_events:
            raise ValueError("checkpoint has processed events but no maximum event time")
        pending_count = 0
        for window_key, window in engine.pending.items():
            pending_count += cls._validate_pending_window(window_key, window, config)
        completed_count = sum(cls._validate_completed_window(window) for window in engine.completed)
        if pending_count + completed_count != engine.accepted_events:
            raise ValueError("checkpoint window counts are inconsistent")
        return engine

    @staticmethod
    def _validate_pending_window(window_key: Any, window: Any, config: EngineConfig) -> int:
        if not isinstance(window, dict):
            raise ValueError("checkpoint pending window is invalid")
        key = window.get("key")
        start = window.get("window_start")
        end = window.get("window_end")
        count = window.get("count")
        finalization = window.get("finalization_microseconds")
        try:
            total = Decimal(str(window.get("total")))
        except InvalidOperation as error:
            raise ValueError("checkpoint pending total is invalid") from error
        if (
            not isinstance(key, str)
            or not key
            or type(start) is not int
            or type(end) is not int
            or end != start + config.window_seconds
            or type(count) is not int
            or count < 1
            or type(finalization) is not int
            or finalization != (end + config.allowed_lateness_seconds) * 1_000_000
            or not total.is_finite()
            or EventTimeEngine._window_key(key, start) != window_key
        ):
            raise ValueError("checkpoint pending window is inconsistent")
        return count

    @staticmethod
    def _validate_completed_window(window: Any) -> int:
        if not isinstance(window, dict):
            raise ValueError("checkpoint completed window is invalid")
        count = window.get("count")
        key = window.get("key")
        try:
            total = Decimal(str(window.get("total")))
        except InvalidOperation as error:
            raise ValueError("checkpoint completed total is invalid") from error
        start = window.get("window_start")
        end = window.get("window_end")
        if (
            type(count) is not int
            or count < 1
            or not isinstance(key, str)
            or not key
            or not total.is_finite()
            or not isinstance(start, str)
            or not isinstance(end, str)
        ):
            raise ValueError("checkpoint completed window is inconsistent")
        try:
            start_time = datetime.fromisoformat(start.replace("Z", "+00:00"))
            end_time = datetime.fromisoformat(end.replace("Z", "+00:00"))
        except ValueError as error:
            raise ValueError("checkpoint completed timestamps are invalid") from error
        if start_time.utcoffset() is None or end_time.utcoffset() is None or end_time <= start_time:
            raise ValueError("checkpoint completed timestamps are invalid")
        return count

    def _window_bounds(self, event_time: datetime) -> tuple[int, int, int]:
        delta = event_time - EPOCH
        event_microseconds = (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
        window_microseconds = self.config.window_seconds * 1_000_000
        start_microseconds = (event_microseconds // window_microseconds) * window_microseconds
        window_start = EPOCH + timedelta(microseconds=start_microseconds)
        window_end = window_start + timedelta(seconds=self.config.window_seconds)
        window_finalizes = window_end + timedelta(seconds=self.config.allowed_lateness_seconds)
        window_start_seconds = self._epoch_seconds(window_start)
        window_end_seconds = self._epoch_seconds(window_end)
        finalization_microseconds = self._epoch_microseconds(window_finalizes)
        return window_start_seconds, window_end_seconds, finalization_microseconds

    @staticmethod
    def _epoch_seconds(value: datetime) -> int:
        delta = value - EPOCH
        if delta.microseconds:
            raise ValueError("expected a whole-second UTC timestamp")
        return delta.days * 86_400 + delta.seconds

    @staticmethod
    def _epoch_microseconds(value: datetime) -> int:
        delta = value - EPOCH
        return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds

    @staticmethod
    def _add_decimal(left: Decimal, right: Decimal) -> Decimal:
        lowest_exponent = min(left.as_tuple().exponent, right.as_tuple().exponent)
        highest_adjusted = max(left.adjusted(), right.adjusted()) + 1
        precision = max(1, highest_adjusted - lowest_exponent + 1)
        with localcontext() as context:
            context.prec = precision
            return left + right

    @staticmethod
    def _window_key(key: str, start: int) -> str:
        return json.dumps([key, start], separators=(",", ":"))

    def _close_ready_windows(self, watermark: datetime | None) -> None:
        if watermark is None:
            return
        watermark_microseconds = self._epoch_microseconds(watermark)
        ready = []
        for key, window in self.pending.items():
            if watermark_microseconds >= window["finalization_microseconds"]:
                ready.append(key)
        for key in sorted(ready):
            self.completed.append(self._result(self.pending.pop(key)))
        self.completed.sort(key=lambda row: (row["window_start"], row["key"]))

    @staticmethod
    def _result(window: dict[str, Any]) -> dict[str, Any]:
        return {
            "key": window["key"],
            "window_start": (EPOCH + timedelta(seconds=window["window_start"]))
            .isoformat()
            .replace("+00:00", "Z"),
            "window_end": (EPOCH + timedelta(seconds=window["window_end"]))
            .isoformat()
            .replace("+00:00", "Z"),
            "count": window["count"],
            "total": Event._canonical_decimal(Decimal(window["total"])),
        }

    @staticmethod
    def _format_time(value: datetime | None) -> str | None:
        if value is None:
            return None
        return value.isoformat().replace("+00:00", "Z")
