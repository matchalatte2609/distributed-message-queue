# mqserver

An asyncio pub/sub message broker over raw TCP, built from scratch — no
frameworks, no dependencies. Supports fan-out and competing-consumer
delivery, per-topic replay with consumer catch-up, and per-consumer
backpressure with a slow-consumer eviction policy.

```
 publisher ──┐                       ┌── subscriber (all)
 publisher ──┼──▶  mqserver  ────────┼── subscriber (all)
 publisher ──┘    topic registry     └── worker (one, round-robin)
                  replay cache
                  per-consumer queues
```

## Features

- **Newline-delimited JSON protocol over TCP** — inspect it with `nc`, no
  client SDK required. See [PROTOCOL.md](PROTOCOL.md).
- **Two delivery modes per message**: `all` (fan-out to every subscriber)
  and `one` (work-queue semantics, round-robin across subscribers).
- **Replay cache**: each topic keeps its last N messages; a subscriber
  reconnecting with `last_seen` receives exactly what it missed.
  Undelivered `one` messages wait in the cache for the next worker.
- **Backpressure by design**: every connection's outbound traffic flows
  through a bounded queue drained by a task that honors TCP flow control
  (`writer.drain()`). One stalled consumer cannot grow broker memory —
  when its queue fills, it is dropped and everyone else keeps streaming.
- **Robust framing**: oversized messages get an error reply and the
  connection recovers at the next line instead of dying.

## Quick start

Run the broker (stdlib only, Python ≥ 3.10):

```sh
python -m mqserver --port 7000 -v
```

Talk to it with the bundled client:

```python
import asyncio
from mqserver.client import MQClient

async def main():
    sub = await MQClient.connect(port=7000)
    await sub.subscribe("news")

    pub = await MQClient.connect(port=7000)
    await pub.publish("news", "hello world")

    message = await sub.get(timeout=2)
    print(message)  # {'command': 'send', 'topic': 'news', 'msg': 'hello world', ..., 'index': 0}

asyncio.run(main())
```

Or with netcat:

```sh
$ nc localhost 7000
{"command": "subscribe", "topic": "news"}
{"success": true}
```

## Design notes

**Why a bounded queue per consumer?** A naive broker calls
`writer.write()` and moves on; asyncio happily buffers unbounded bytes for
a consumer that stopped reading, so one slow client eventually takes the
process down. Here every session owns an `asyncio.Queue(maxsize=N)`
drained by a dedicated task that awaits `drain()` (TCP flow control). The
publish path stays O(1) and non-blocking; when a consumer's queue fills,
the broker drops that consumer instead of degrading for everyone else.

**Why round-robin for `one` delivery?** Random selection needs an O(N)
copy of the subscriber set per message and gives lumpy work distribution.
A per-topic rotation deque gives O(1) picks and exact fairness, skipping
subscribers whose connections died but haven't been reaped yet.

**Replay semantics**: `all` messages stay cached (up to `--cache-size`)
for any future subscriber; `one` messages are cached only when no
consumer was available, and are consumed by the first replay that
delivers them — a lightweight work queue that survives consumer gaps.

## Tests

```sh
python -m venv .venv && .venv/bin/pip install -e ".[dev]"
.venv/bin/pytest
```

The suite drives real TCP connections end to end: fan-out, round-robin
fairness, replay/catch-up, framing recovery, and a slow-consumer flood
that asserts the stalled client is dropped while a healthy one receives
every message.

## Benchmarks

```sh
python benchmarks/bench.py --mode fanout --subscribers 4 --messages 20000
python benchmarks/bench.py --mode queue --subscribers 4 --messages 20000
```

The broker runs as a separate process; latency is end-to-end over
loopback. Baseline on an Apple Silicon laptop (macOS, Python 3.14,
~256-byte payloads, 100 publishes in flight):

| mode | subscribers | published/s | delivered/s | p50 | p99 |
|---|---|---|---|---|---|
| fanout (`all`) | 1 | 33.6k | 33.6k | 2.9 ms | 3.2 ms |
| fanout (`all`) | 4 | 24.2k | 97.0k | 3.8 ms | 5.4 ms |
| queue (`one`) | 4 | 33.9k | 33.9k | 2.8 ms | 3.2 ms |

## Roadmap

- **Phase 1 — Durability**: per-topic write-ahead log with configurable
  fsync policy, crash recovery, log-offset-based catch-up and retention.
- **Phase 2 — Replication**: static-leader replication with configurable
  ack levels (`acks=leader` / `acks=all`), manual failover.
- **Phase 3 — Observability**: delivery metrics, consumer lag, and a
  worker-pipeline demo app.
