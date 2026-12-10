# Event Window Engine

[![Quality](https://github.com/vankudothuadhinaik/event-window-engine/actions/workflows/quality.yml/badge.svg)](https://github.com/vankudothuadhinaik/event-window-engine/actions/workflows/quality.yml)

A small, dependency-free Python processor for event-time tumbling windows. It handles out-of-order events, watermarks, bounded lateness, duplicate IDs, and local checkpoint recovery from a JSON Lines file.

This is an educational, single-process prototype. It is not a distributed stream processor or a replacement for Apache Flink, Spark Structured Streaming, or Kafka Streams.

## Live demo

**[Run it in your browser](https://vankudothuadhinaik.github.io/event-window-engine/)**: edit the events, change the window and lateness settings, and see which rows are accepted, late, duplicate or rejected, line by line. The page runs this exact Python engine in the browser with [Pyodide](https://pyodide.org); nothing is uploaded. Source: [`site/`](site/).

## Capabilities

- UTC-aligned, keyed tumbling windows with exact decimal sums.
- A watermark based on the maximum event time observed minus a configurable out-of-order allowance.
- A bounded grace period for late events; events for finalized windows are written to a separate output.
- Canonical duplicate detection and rejection of conflicting event IDs.
- Atomic local checkpoints containing window state and the next input line to process.
- Resume checks that reject changed input files or incompatible window configuration.
- Deterministic fixture and local CI verification; no cloud account, message broker, or external service is needed.

## Processing flow

~~~mermaid
flowchart LR
    A[JSONL input] --> B[Validate and deduplicate]
    B --> C[Advance event-time watermark]
    C --> D[Keyed tumbling-window state]
    D -->|watermark reaches close time| E[Window results]
    C -->|window already finalized| F[Late-event output]
    B -->|invalid or conflicting| G[Rejected-record output]
    D --> H[Atomic local checkpoint]
    H -->|resume at saved line| B
~~~

## Input contract

Each non-empty input line must be a JSON object with these fields:

| Field | Type | Description |
| --- | --- | --- |
| <code>event_id</code> | Non-empty string | Stable event identity |
| <code>key</code> | Non-empty string | Window aggregation key |
| <code>event_time</code> | ISO-8601 string with timezone | When the event happened |
| <code>value</code> | Finite JSON number | Value included in the window sum |

Values support up to 38 significant digits and decimal exponents from -308 through +308. The engine aggregates with decimal arithmetic to avoid binary floating-point rounding.

Identical event IDs with the same normalized timestamp, key, and numeric value are counted as duplicates and ignored. Reusing an ID with different content is rejected. Blank lines are ignored; malformed JSON, invalid UTF-8, non-object rows, missing fields, invalid timestamps, and unsupported numeric values are written to the rejected-record output with their line number and reason.

## Install and run

Requires Python 3.11 or newer. Runtime code uses only the Python standard library.

~~~console
python -m pip install -e .
python -m eventwindow examples/events.jsonl --output-dir output
~~~

The example uses 60-second windows, a 20-second out-of-order allowance, and 15 seconds of allowed lateness. Results are written to:

| File | Contents |
| --- | --- |
| <code>output/windows.jsonl</code> | Final keyed-window counts and sums |
| <code>output/late-events.jsonl</code> | Events arriving after their windows are final |
| <code>output/rejected-records.jsonl</code> | Invalid rows and conflicting IDs |
| <code>output/summary.json</code> | Input digest, configuration, and processing counts |
| <code>output/checkpoint.json</code> | Recovery state |

Decimal values in reports are serialized as strings so they retain their exact precision.

## Demonstrate checkpoint recovery

Stop after three input records, then resume with the same input and configuration:

~~~console
python -m eventwindow examples/events.jsonl --output-dir output --checkpoint-every 2 --max-records 3
python -m eventwindow examples/events.jsonl --output-dir output --checkpoint-every 2
~~~

The first command saves a checkpoint and exits. The second skips lines already recorded in that checkpoint and finishes the file. Resume requires the same input bytes and window configuration. Remove <code>output/checkpoint.json</code> to start over.

## Expected example output

The fixture includes an out-of-order event inside the lateness grace period, an event that advances the watermark, an event that is too late, and a timestamp without a timezone. A completed run reports:

~~~text
Processing complete: 4 accepted, 0 duplicates, 1 too-late, 1 rejected, 3 windows.
~~~

The first row in <code>windows.jsonl</code> is:

~~~json
{"count":2,"key":"orders","total":"60","window_end":"2026-12-01T00:01:00Z","window_start":"2026-12-01T00:00:00Z"}
~~~

## Verification

GitHub Actions runs Ruff linting and formatting checks plus the standard-library test suite. The tests cover watermark and lateness boundaries, decimal precision, duplicate and conflicting IDs, timezone validation, datetime limits, checkpoint validation, malformed input, and end-to-end CLI resume.

Run the checks locally:

~~~console
ruff check src tests
ruff format --check src tests
python -m unittest discover -s tests -v
~~~

## Scope and limitations

- Processes one local file in one process; there is no Kafka connector or distributed coordination.
- Implements fixed tumbling windows only; joins, session windows, dynamic schemas, and distributed state are out of scope.
- Checkpoints retain seen event IDs and aggregate state, so memory and checkpoint size grow with input.
- Checkpoint replacement is atomic on the local filesystem. The checkpoint and four output files are not committed as one transaction; rerunning the unchanged file reconstructs the outputs.
- It does not provide distributed exactly-once delivery, production durability, or service-level performance guarantees.

## Concepts

The project uses event-time, watermark, allowed-lateness, and checkpoint terminology described in [Apache Flink's time concepts](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/time/) and [checkpoint documentation](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/checkpoints/). This is an independent, intentionally small implementation and does not claim Flink compatibility.

## License

MIT. See [LICENSE](LICENSE).
