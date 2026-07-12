"""Throughput/latency benchmark against a broker running as a subprocess.

Usage:
    python benchmarks/bench.py --mode fanout --subscribers 4 --messages 20000
    python benchmarks/bench.py --mode queue --subscribers 4 --messages 20000

Latency is measured end to end (publisher event loop -> broker process ->
subscriber event loop) on loopback, using wall-clock nanoseconds embedded
in each message.
"""

import argparse
import asyncio
import json
import platform
import socket
import statistics
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from mqserver.client import MQClient  # noqa: E402

TOPIC = "bench"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def wait_for_port(port: int, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while True:
        try:
            _, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.close()
            await writer.wait_closed()
            return
        except OSError:
            if time.monotonic() > deadline:
                raise RuntimeError("broker did not come up")
            await asyncio.sleep(0.05)


async def consume(client: MQClient, latencies: list, stop_after: asyncio.Event) -> None:
    while True:
        try:
            message = await client.get(timeout=2)
        except (asyncio.TimeoutError, ConnectionError):
            if stop_after.is_set():
                return
            continue
        sent_ns = json.loads(message["msg"])["t"]
        latencies.append((time.time_ns() - sent_ns) / 1e6)


async def run(args: argparse.Namespace) -> None:
    port = free_port()
    proc = subprocess.Popen(
        [sys.executable, "-m", "mqserver", "--port", str(port), "--max-queue", "20000"],
        cwd=Path(__file__).resolve().parents[1],
    )
    try:
        await wait_for_port(port)

        subscribers = []
        latencies: list = []
        stop = asyncio.Event()
        consumers = []
        for _ in range(args.subscribers):
            sub = await MQClient.connect("127.0.0.1", port)
            await sub.subscribe(TOPIC, replay=False)
            subscribers.append(sub)
            consumers.append(asyncio.create_task(consume(sub, latencies, stop)))

        padding = "x" * max(0, args.size - 40)
        delivery = "all" if args.mode == "fanout" else "one"
        expected = args.messages * (args.subscribers if args.mode == "fanout" else 1)

        pub = await MQClient.connect("127.0.0.1", port)
        window = asyncio.Semaphore(args.inflight)

        async def publish_one(i: int) -> None:
            body = json.dumps({"seq": i, "t": time.time_ns(), "pad": padding})
            try:
                await pub.publish(TOPIC, body, delivery=delivery, cache=False)
            finally:
                window.release()

        started = time.perf_counter()
        tasks = []
        for i in range(args.messages):
            await window.acquire()
            tasks.append(asyncio.create_task(publish_one(i)))
        await asyncio.gather(*tasks)

        while len(latencies) < expected:
            await asyncio.sleep(0.01)
        elapsed = time.perf_counter() - started
        stop.set()

        for task in consumers:
            task.cancel()
        await pub.close()
        for sub in subscribers:
            await sub.close()

        latencies.sort()

        def pct(p: float) -> float:
            return latencies[min(len(latencies) - 1, int(len(latencies) * p))]

        print(f"platform:     {platform.platform()} / Python {platform.python_version()}")
        print(f"mode:         {args.mode} ({delivery}), {args.subscribers} subscriber(s)")
        print(f"messages:     {args.messages} published, {len(latencies)} delivered")
        print(f"payload:      ~{args.size} bytes, {args.inflight} in flight")
        print(f"elapsed:      {elapsed:.2f}s")
        print(f"published/s:  {args.messages / elapsed:,.0f}")
        print(f"delivered/s:  {len(latencies) / elapsed:,.0f}")
        print(
            f"latency ms:   p50={pct(0.50):.2f}  p95={pct(0.95):.2f}  "
            f"p99={pct(0.99):.2f}  max={latencies[-1]:.2f}"
        )
        print(f"mean ms:      {statistics.fmean(latencies):.2f}")
    finally:
        proc.terminate()
        proc.wait()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["fanout", "queue"], default="fanout")
    parser.add_argument("--subscribers", type=int, default=1)
    parser.add_argument("--messages", type=int, default=20000)
    parser.add_argument("--size", type=int, default=256, help="approx payload bytes")
    parser.add_argument("--inflight", type=int, default=100, help="publish window depth")
    args = parser.parse_args()
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
