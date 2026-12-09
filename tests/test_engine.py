from __future__ import annotations

import unittest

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


if __name__ == "__main__":
    unittest.main()
