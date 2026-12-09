# Event Window Engine

A dependency-free Python prototype for processing newline-delimited events by **event time**. It groups events into keyed tumbling windows, advances a watermark, accepts events during a configured lateness grace period, and saves atomic checkpoints that resume from the last committed input line.

It is a small learning engine for stream-processing semantics, not a distributed system or a replacement for Apache Flink, Spark Structured Streaming, or Kafka Streams.

## Processing flow

```mermaid
flowchart LR
    A[JSONL input] --> B[Validate and deduplicate]
    B --> C[Advance event-time watermark]
    C --> D[Keyed tumbling-window state]
    D -->|watermark plus lateness| E[Window results]
    C -->|window already final| F[Late-event output]
    B -->|invalid or conflicting| G[Rejected-record output]
    D --> H[Atomic local checkpoint]
    H -->|resume at saved line| B
```

## What it demonstrates

- Event-time tumbling windows and deterministic aggregates.
- Watermarks derived from the maximum event timestamp observed minus an out-of-order allowance.
- A separate allowed-lateness period before a window is finalized.
- A late-event output for events arriving after their window is final.
- Exact duplicate suppression and conflicting event-ID rejection.
- Atomic local checkpoints containing input position and operator state.
- Resume protection: a checkpoint is rejected if the input file or window configuration differs.
- Reproducible fixture, expected outputs, and CI checks with no external services.

## Data contract

Each non-empty line must be a JSON object with:

| Field | Type | Meaning |
| --- | --- | --- |
| event_id | non-empty string | Stable identity used for duplicate detection |
| key | non-empty string | Aggregation key |
| event_time | ISO-8601 string with timezone | When the event happened |
| value | finite JSON number | Value added to the window sum |

Identical repeated IDs are counted as duplicates and ignored. A repeated ID with a different canonical payload is written to the rejected-record output. Malformed records are rejected with their input line number and reason. Events for a finalized window go to the late-event output.

## Quick start

Requires Python 3.11 or newer. Runtime code uses only the Python standard library.

~~~powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e .
event-window examples/events.jsonl --output-dir output
~~~

The demo uses 60-second windows, a 20-second out-of-order allowance, and 15 seconds of allowed lateness. Inspect output/windows.jsonl, output/late-events.jsonl, output/rejected-records.jsonl, and output/summary.json.

To demonstrate checkpoint recovery, stop after three input rows and resume:

~~~powershell
event-window examples/events.jsonl --output-dir output --checkpoint-every 2 --max-records 3
event-window examples/events.jsonl --output-dir output --checkpoint-every 2
~~~

The first command saves a checkpoint and exits. The second skips already committed input lines and completes processing. Delete output/checkpoint.json to start from the beginning. The checkpoint digest intentionally prevents resuming if the input file changes.

## Reproducible example

The fixture contains a valid out-of-order event arriving inside the grace period, a later event that closes the first window, a too-late event, and a timezone-free invalid record. A completed run produces:

~~~text
Processing complete: 4 accepted, 0 duplicates, 1 too-late, 1 rejected, 3 windows.
~~~

Expected windows.jsonl:

~~~json
{"count":2,"key":"orders","total":"60","window_end":"2026-12-01T00:01:00Z","window_start":"2026-12-01T00:00:00Z"}
{"count":1,"key":"orders","total":"20","window_end":"2026-12-01T00:02:00Z","window_start":"2026-12-01T00:01:00Z"}
{"count":1,"key":"orders","total":"40","window_end":"2026-12-01T00:03:00Z","window_start":"2026-12-01T00:02:00Z"}
~~~

The result is deterministic because the engine uses only event timestamps, the explicit watermark policy, and a fixed input fixture.

## Verification

GitHub Actions runs Ruff and the standard-library test suite on every push and pull request. The tests check watermark progression, allowed and too-late events, duplicate/conflicting IDs, timezone validation, and equivalent results after checkpoint recovery.

Run the same checks locally:

~~~powershell
ruff check src tests
ruff format --check src tests
python -m unittest discover -s tests -v
~~~

## Design boundaries

- One local process and one ordered input file; no Kafka connector or distributed coordination.
- Fixed tumbling windows; no joins, sessions, triggers, or dynamic schemas.
- The checkpoint records all seen event IDs and results, so state grows with the input. It is designed for a small demonstration, not unbounded production streams.
- Atomic checkpoint replacement assumes a local filesystem with same-directory rename semantics. It does not provide distributed exactly-once delivery or coordinate output commits with an external sink.
- The engine emits final outputs as local files after end-of-input. It does not claim production-grade durability or service-level performance.

## Concepts and references

The project uses the event-time, watermark, allowed-lateness, and checkpoint vocabulary described in the [Apache Flink time concepts](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/time/) and [checkpoint documentation](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/checkpoints/). This is an independent, intentionally small implementation; it does not copy Flink code or claim Flink compatibility.

## License

MIT. See LICENSE.
