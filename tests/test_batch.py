from __future__ import annotations

import json
import shutil
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from eventwindow.batch import run_text
from eventwindow.cli import main
from eventwindow.core import EngineConfig

FIXTURE = Path(__file__).parents[1] / "examples" / "events.jsonl"


def read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


class BatchTests(unittest.TestCase):
    def test_matches_command_line_outputs_on_the_example(self) -> None:
        with tempfile.TemporaryDirectory(prefix="event-window-batch-") as directory:
            output = Path(directory) / "output"
            source = Path(directory) / "events.jsonl"
            shutil.copyfile(FIXTURE, source)
            argv = ["event-window", str(source), "--output-dir", str(output)]
            with patch.object(sys, "argv", argv), redirect_stdout(StringIO()):
                self.assertEqual(main(), 0)
            result = run_text(FIXTURE.read_text(encoding="utf-8"))
            self.assertEqual(result["windows"], read_jsonl(output / "windows.jsonl"))
            self.assertEqual(result["late_events"], read_jsonl(output / "late-events.jsonl"))
            self.assertEqual(
                result["rejected_records"], read_jsonl(output / "rejected-records.jsonl")
            )
            cli_summary = json.loads((output / "summary.json").read_text(encoding="utf-8"))
            for key, value in result["summary"].items():
                self.assertEqual(cli_summary[key], value)

    def test_trace_labels_every_outcome(self) -> None:
        result = run_text(FIXTURE.read_text(encoding="utf-8"))
        self.assertEqual(
            [item["status"] for item in result["trace"]],
            [
                "accepted",
                "accepted",
                "accepted (late, within grace)",
                "accepted",
                "too late",
                "rejected",
            ],
        )

    def test_duplicates_blank_lines_and_bad_json(self) -> None:
        text = (
            '{"event_id":"a","key":"k","event_time":"2026-12-01T00:00:01Z","value":1.10}\n'
            "\n"
            '{"event_id":"a","key":"k","event_time":"2026-12-01T00:00:01Z","value":1.10}\n'
            "not json\n"
            "[1]\n"
        )
        result = run_text(text, EngineConfig(window_seconds=10))
        self.assertEqual(
            [item["status"] for item in result["trace"]],
            ["accepted", "duplicate", "rejected", "rejected"],
        )
        self.assertEqual(result["windows"][0]["total"], "1.1")


if __name__ == "__main__":
    unittest.main()
