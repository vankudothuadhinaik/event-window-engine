from __future__ import annotations

import unittest
from decimal import Decimal

from eventwindow.core import EngineConfig, EventTimeEngine


def row(event_id: str, timestamp: str, value: int = 1) -> dict[str, object]:
    return {
        "event_id": event_id,
        "key": "orders",
        "event_time": timestamp,
        "value": value,
    }


class EventTimeEngineTests(unittest.TestCase):
    def setUp(self) -> None:
        self.config = EngineConfig(
            window_seconds=60,
            out_of_order_seconds=20,
            allowed_lateness_seconds=15,
        )

    def test_watermark_accepts_grace_period_then_routes_too_late_event(self) -> None:
        engine = EventTimeEngine(self.config)
        engine.process(1, row("one", "2026-12-01T00:00:10Z", 10))
        engine.process(2, row("two", "2026-12-01T00:01:10Z", 20))
        self.assertEqual(engine.completed, [])

        engine.process(3, row("late-but-allowed", "2026-12-01T00:00:40Z", 50))
        engine.process(4, row("advance-watermark", "2026-12-01T00:02:15Z", 40))
        engine.process(5, row("too-late", "2026-12-01T00:00:45Z", 999))
        engine.finish()

        first = engine.completed[0]
        self.assertEqual((first["count"], first["total"]), (2, "60"))
        self.assertEqual(engine.late_accepted_events, 1)
        self.assertEqual(engine.late_events, 1)
        self.assertEqual(engine.late_records[0]["reason"], "window_finalized")

    def test_identical_event_id_is_deduplicated_and_conflict_is_rejected(self) -> None:
        engine = EventTimeEngine(self.config)
        original = row("same", "2026-12-01T00:00:10Z", 1)
        engine.process(1, original)
        engine.process(2, original.copy())
        engine.process(3, row("same", "2026-12-01T00:00:10Z", 2))

        self.assertEqual(engine.accepted_events, 1)
        self.assertEqual(engine.duplicate_events, 1)
        self.assertEqual(engine.rejected_records[0]["reason"], "conflicting_event_id")

    def test_resume_matches_uninterrupted_processing(self) -> None:
        rows = [
            row("one", "2026-12-01T00:00:10Z", 10),
            row("two", "2026-12-01T00:01:10Z", 20),
            row("three", "2026-12-01T00:00:40Z", 50),
            row("four", "2026-12-01T00:02:15Z", 40),
        ]
        uninterrupted = EventTimeEngine(self.config)
        for line_number, value in enumerate(rows, start=1):
            uninterrupted.process(line_number, value)
        uninterrupted.finish()

        partial = EventTimeEngine(self.config)
        for line_number, value in enumerate(rows[:2], start=1):
            partial.process(line_number, value)
        restored = EventTimeEngine.from_state(
            partial.to_state("fixture-sha256"), self.config, "fixture-sha256"
        )
        for line_number, value in enumerate(rows[2:], start=3):
            restored.process(line_number, value)
        restored.finish()

        self.assertEqual(restored.completed, uninterrupted.completed)
        self.assertEqual(restored.summary(), uninterrupted.summary())

    def test_checkpoint_rejects_different_input_or_config(self) -> None:
        engine = EventTimeEngine(self.config)
        state = engine.to_state("source-a")
        with self.assertRaisesRegex(ValueError, "different input"):
            EventTimeEngine.from_state(state, self.config, "source-b")
        with self.assertRaisesRegex(ValueError, "config"):
            EventTimeEngine.from_state(state, EngineConfig(window_seconds=30), "source-a")
        incomplete = state.copy()
        incomplete.pop("completed")
        with self.assertRaisesRegex(ValueError, "missing required fields"):
            EventTimeEngine.from_state(incomplete, self.config, "source-a")

    def test_timezone_is_required(self) -> None:
        engine = EventTimeEngine(self.config)
        engine.process(1, row("bad-time", "2026-12-01T00:00:10", 1))
        self.assertEqual(engine.rejected_records[0]["reason"], "event_time must include a timezone")
        self.assertIsNone(engine.watermark)

    def test_numeric_strings_and_boolean_values_are_rejected(self) -> None:
        engine = EventTimeEngine(self.config)
        engine.process(1, row("numeric-string", "2026-12-01T00:00:10Z", "10"))
        engine.process(2, row("boolean", "2026-12-01T00:00:10Z", True))
        self.assertEqual(len(engine.rejected_records), 2)
        self.assertTrue(
            all(item["reason"] == "value must be a JSON number" for item in engine.rejected_records)
        )

    def test_equivalent_decimal_spellings_are_duplicates(self) -> None:
        engine = EventTimeEngine(self.config)
        first = row("same-number", "2026-12-01T00:00:10Z", Decimal("1.0"))
        second = row("same-number", "2026-12-01T00:00:10Z", Decimal("1.00"))
        engine.process(1, first)
        engine.process(2, second)
        self.assertEqual(engine.accepted_events, 1)
        self.assertEqual(engine.duplicate_events, 1)
        engine.finish()
        self.assertEqual(engine.completed[0]["total"], "1")

    def test_large_decimal_aggregation_does_not_round(self) -> None:
        engine = EventTimeEngine(self.config)
        timestamp = "2026-12-01T00:00:10Z"
        engine.process(1, row("large", timestamp, Decimal("1e28")))
        engine.process(2, row("unit", timestamp, Decimal("1")))
        engine.finish()
        self.assertEqual(
            engine.completed[0]["total"],
            "10000000000000000000000000001",
        )

    def test_fractional_watermark_closes_windows_without_precision_loss(self) -> None:
        engine = EventTimeEngine(self.config)
        engine.process(1, row("first", "2026-12-01T00:00:10.000001Z"))
        engine.process(2, row("advance", "2026-12-01T00:01:35.000001Z"))
        self.assertEqual(len(engine.completed), 1)

    def test_unrepresentable_window_is_rejected_without_advancing_watermark(self) -> None:
        engine = EventTimeEngine(self.config)
        engine.process(1, row("overflow", "9999-12-31T23:59:59.999999Z"))
        self.assertEqual(engine.accepted_events, 0)
        self.assertIsNone(engine.watermark)
        self.assertIn("cannot fit", engine.rejected_records[0]["reason"])

    def test_timezone_normalization_overflow_is_rejected(self) -> None:
        engine = EventTimeEngine(self.config)
        engine.process(1, row("offset-overflow", "0001-01-01T00:00:00+01:00"))
        self.assertEqual(engine.accepted_events, 0)
        self.assertIn("outside the supported", engine.rejected_records[0]["reason"])
        self.assertIsNone(engine.watermark)

    def test_unreasonably_large_durations_are_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "supported datetime range"):
            EngineConfig(window_seconds=10**30)

    def test_input_line_numbers_must_increase(self) -> None:
        engine = EventTimeEngine(self.config)
        engine.process(1, row("first", "2026-12-01T00:00:10Z"))
        with self.assertRaisesRegex(ValueError, "strictly increasing"):
            engine.process(1, row("again", "2026-12-01T00:00:11Z"))

    def test_finish_is_idempotent_and_closes_engine_to_more_input(self) -> None:
        engine = EventTimeEngine(self.config)
        engine.process(1, row("first", "2026-12-01T00:00:10Z"))
        engine.finish()
        completed = engine.completed.copy()
        engine.finish()
        self.assertEqual(engine.completed, completed)
        with self.assertRaisesRegex(RuntimeError, "after the engine is finished"):
            engine.process(2, row("second", "2026-12-01T00:00:20Z"))


if __name__ == "__main__":
    unittest.main()
