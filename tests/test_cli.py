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

from eventwindow.cli import main


class CommandLineTests(unittest.TestCase):
    def test_checkpoint_stop_and_resume_writes_expected_outputs(self) -> None:
        fixture = Path(__file__).parents[1] / "examples" / "events.jsonl"
        with tempfile.TemporaryDirectory(prefix="event-window-test-") as directory:
            temporary = Path(directory)
            input_path = temporary / "events.jsonl"
            output_dir = temporary / "output"
            shutil.copyfile(fixture, input_path)

            with (
                patch.object(
                    sys,
                    "argv",
                    [
                        "event-window",
                        str(input_path),
                        "--output-dir",
                        str(output_dir),
                        "--checkpoint-every",
                        "2",
                        "--max-records",
                        "3",
                    ],
                ),
                redirect_stdout(StringIO()) as first_output,
            ):
                self.assertEqual(main(), 0)
            self.assertIn("Checkpoint saved after input line 3", first_output.getvalue())
            self.assertFalse((output_dir / "windows.jsonl").exists())

            with (
                patch.object(
                    sys,
                    "argv",
                    [
                        "event-window",
                        str(input_path),
                        "--output-dir",
                        str(output_dir),
                        "--checkpoint-every",
                        "2",
                    ],
                ),
                redirect_stdout(StringIO()) as resumed_output,
            ):
                self.assertEqual(main(), 0)

            summary = json.loads((output_dir / "summary.json").read_text(encoding="utf-8"))
            windows = [
                json.loads(line)
                for line in (output_dir / "windows.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            self.assertIn("Processing complete: 4 accepted", resumed_output.getvalue())
            self.assertEqual(summary["input_records"], 6)
            self.assertEqual(summary["late_accepted_events"], 1)
            self.assertEqual(len(windows), 3)
            self.assertEqual((windows[0]["count"], windows[0]["total"]), (2, "60"))


if __name__ == "__main__":
    unittest.main()
