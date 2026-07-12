import argparse
import asyncio
import logging

from . import protocol
from .broker import DEFAULT_CACHE_SIZE
from .server import DEFAULT_MAX_QUEUE, DEFAULT_PORT, MQServer


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="mqserver", description="Asyncio pub/sub message broker over TCP"
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument(
        "--cache-size",
        type=int,
        default=DEFAULT_CACHE_SIZE,
        help="replayable messages kept per topic (default %(default)s)",
    )
    parser.add_argument(
        "--max-queue",
        type=int,
        default=DEFAULT_MAX_QUEUE,
        help="outbound messages buffered per client before it is dropped "
        "as a slow consumer; must be >= cache size (default %(default)s)",
    )
    parser.add_argument(
        "--max-line",
        type=int,
        default=protocol.DEFAULT_MAX_LINE,
        help="maximum wire message size in bytes (default %(default)s)",
    )
    parser.add_argument("-v", "--verbose", action="count", default=0)
    args = parser.parse_args()

    level = (
        logging.WARNING
        if args.verbose == 0
        else logging.INFO
        if args.verbose == 1
        else logging.DEBUG
    )
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    server = MQServer(
        cache_size=args.cache_size, max_queue=args.max_queue, max_line=args.max_line
    )
    try:
        asyncio.run(server.serve_forever(host=args.host, port=args.port))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
