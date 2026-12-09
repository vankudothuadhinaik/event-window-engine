"""Command-line interface for local JSONL event-time processing."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from decimal import Decimal
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

from eventwindow.core import EngineConfig, EventTimeEngine


def file_digest(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_json(path: Path, value: Any) -> None:
    atomic_write(path, json.dumps(value, indent=2, sort_keys=True) + "\n")


def write_jsonl(path: Path, records: list[dict[str, Any]]) -> None:
    content = "".join(
        json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n" for record in records
    )
    atomic_write(path, content)


def atomic_write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path: Path | None = None
    try:
        with NamedTemporaryFile(
            "w",
            encoding="utf-8",
            newline="\n",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as stream:
            temporary_path = Path(stream.name)
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary_path, path)
    finally:
        if temporary_path is not None and temporary_path.exists():
            temporary_path.unlink()


def load_or_create_engine(
    checkpoint: Path, config: EngineConfig, source_digest: str
) -> EventTimeEngine:
    if not checkpoint.exists():
        return EventTimeEngine(config)
    with checkpoint.open(encoding="utf-8") as stream:
        state = json.load(stream)
    return EventTimeEngine.from_state(state, config, source_digest)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, help="Input newline-delimited JSON file.")
    parser.add_argument("--output-dir", type=Path, default=Path("output"))
    parser.add_argument("--window-seconds", type=int, default=60)
    parser.add_argument("--out-of-order-seconds", type=int, default=20)
    parser.add_argument("--allowed-lateness-seconds", type=int, default=15)
    parser.add_argument("--checkpoint-every", type=int, default=100)
    parser.add_argument(
        "--max-records",
        type=int,
        help="Stop after this many new rows and save state, for recovery demonstrations.",
    )
    args = parser.parse_args()
    input_path = args.input.resolve()
    if not input_path.is_file():
        parser.error(f"input file does not exist: {input_path}")
    if args.checkpoint_every < 1:
        parser.error("--checkpoint-every must be positive")
    if args.max_records is not None and args.max_records < 1:
        parser.error("--max-records must be positive")

    config = EngineConfig(
        window_seconds=args.window_seconds,
        out_of_order_seconds=args.out_of_order_seconds,
        allowed_lateness_seconds=args.allowed_lateness_seconds,
    )
    source_digest = file_digest(input_path)
    output_dir = args.output_dir.resolve()
    checkpoint = output_dir / "checkpoint.json"
    engine = load_or_create_engine(checkpoint, config, source_digest)
    handled_this_run = 0

    with input_path.open(encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, start=1):
            if line_number <= engine.next_line:
                continue
            try:
                row = json.loads(line, parse_float=Decimal)
                if not isinstance(row, dict):
                    engine.reject(line_number, row, "record must be a JSON object")
                else:
                    engine.process(line_number, row)
            except json.JSONDecodeError:
                engine.reject(line_number, {"raw": line.rstrip("\r\n")}, "invalid JSON")
            handled_this_run += 1

            if engine.input_records % args.checkpoint_every == 0:
                write_json(checkpoint, engine.to_state(source_digest))
            if args.max_records is not None and handled_this_run >= args.max_records:
                write_json(checkpoint, engine.to_state(source_digest))
                print(
                    f"Checkpoint saved after input line {engine.next_line}; "
                    "rerun the same command without --max-records to resume."
                )
                return 0

    engine.finish()
    write_json(checkpoint, engine.to_state(source_digest))
    write_jsonl(output_dir / "windows.jsonl", engine.completed)
    write_jsonl(output_dir / "late-events.jsonl", engine.late_records)
    write_jsonl(output_dir / "rejected-records.jsonl", engine.rejected_records)
    write_json(
        output_dir / "summary.json",
        {
            "input": str(input_path),
            "source_sha256": source_digest,
            "config": {
                "window_seconds": config.window_seconds,
                "out_of_order_seconds": config.out_of_order_seconds,
                "allowed_lateness_seconds": config.allowed_lateness_seconds,
            },
            **engine.summary(),
        },
    )
    print(
        "Processing complete: "
        f"{engine.accepted_events} accepted, {engine.duplicate_events} duplicates, "
        f"{engine.late_events} too-late, {len(engine.rejected_records)} rejected, "
        f"{len(engine.completed)} windows."
    )
    print(f"Outputs and recovery checkpoint: {output_dir}")
    return 0
