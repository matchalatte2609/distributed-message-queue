"""TCP front-end: per-connection sessions with backpressure, command dispatch."""

import asyncio
import json
import logging
from typing import Any, Dict, Optional

from . import protocol
from .broker import DEFAULT_CACHE_SIZE, Broker

logger = logging.getLogger(__name__)

DEFAULT_PORT = 7000
DEFAULT_MAX_QUEUE = 1000


class Session:
    """The outbound side of one client connection.

    All writes go through a bounded queue drained by a dedicated task that
    awaits writer.drain(), so a slow consumer cannot grow broker memory
    without bound: once its queue fills, the connection is dropped.
    """

    def __init__(self, writer: asyncio.StreamWriter, max_queue: int):
        self._writer = writer
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=max_queue)
        self.closed = False
        peername = writer.get_extra_info("peername")
        self.name = f"{peername[0]}:{peername[1]}" if peername else "<unknown>"
        self._drain_task = asyncio.create_task(self._drain_loop())

    def send(self, obj: Dict[str, Any]) -> bool:
        if self.closed:
            return False
        try:
            self._queue.put_nowait(protocol.encode(obj))
            return True
        except asyncio.QueueFull:
            logger.warning("dropping slow consumer %s", self.name)
            self.abort()
            return False

    def abort(self) -> None:
        """Drop the connection immediately, discarding queued output."""
        if self.closed:
            return
        self.closed = True
        self._drain_task.cancel()
        self._writer.close()

    async def close(self) -> None:
        """Flush queued output, then close the transport."""
        if not self.closed:
            self.closed = True
            try:
                self._queue.put_nowait(None)  # sentinel: drain then stop
            except asyncio.QueueFull:
                self._drain_task.cancel()
            else:
                try:
                    await asyncio.wait_for(asyncio.shield(self._drain_task), timeout=5)
                except (asyncio.TimeoutError, asyncio.CancelledError):
                    self._drain_task.cancel()
        self._writer.close()
        try:
            await self._writer.wait_closed()
        except (ConnectionError, OSError):
            pass

    async def _drain_loop(self) -> None:
        try:
            while True:
                data = await self._queue.get()
                if data is None:
                    return
                self._writer.write(data)
                await self._writer.drain()
        except (ConnectionError, OSError):
            pass  # peer went away; the read side triggers cleanup


class MQServer:
    def __init__(
        self,
        broker: Optional[Broker] = None,
        cache_size: int = DEFAULT_CACHE_SIZE,
        max_queue: int = DEFAULT_MAX_QUEUE,
        max_line: int = protocol.DEFAULT_MAX_LINE,
    ):
        if max_queue < cache_size:
            # Replay enqueues up to cache_size messages in one burst; a
            # smaller queue would drop every replaying subscriber as slow.
            raise ValueError("max_queue must be >= cache_size")
        self.broker = broker if broker is not None else Broker(cache_size=cache_size)
        self._max_queue = max_queue
        self._max_line = max_line

    async def start(self, host: str = "127.0.0.1", port: int = DEFAULT_PORT) -> asyncio.Server:
        server = await asyncio.start_server(self._handle_client, host, port)
        logger.info("listening on %s:%s", host, port)
        return server

    async def serve_forever(self, host: str = "127.0.0.1", port: int = DEFAULT_PORT) -> None:
        server = await self.start(host, port)
        async with server:
            await server.serve_forever()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        session = Session(writer, self._max_queue)
        logger.info("client connected: %s", session.name)
        lines = protocol.LineReader(reader, self._max_line)
        try:
            while not session.closed:
                try:
                    raw = await lines.readline()
                except protocol.LineTooLong:
                    session.send(
                        {
                            "success": False,
                            "reason": f"Message exceeds {self._max_line} byte limit",
                        }
                    )
                    continue
                if raw is None:  # EOF
                    break
                try:
                    text = raw.decode("utf8").strip()
                except UnicodeDecodeError:
                    session.send(
                        {"success": False, "reason": "Could not decode input as UTF-8"}
                    )
                    continue
                if text == "":
                    continue
                if text == "quit":
                    break
                self._handle_line(session, text)
                # A pipelined burst of commands can be parsed without ever
                # blocking on the socket; yield so drain tasks keep pace.
                await asyncio.sleep(0)
        except Exception:
            logger.exception("unhandled error in client loop for %s", session.name)
        finally:
            self.broker.remove_subscriber(session)
            await session.close()
            logger.info("client disconnected: %s", session.name)

    def _handle_line(self, session: Session, text: str) -> None:
        try:
            cmd = json.loads(text)
        except json.JSONDecodeError:
            session.send({"success": False, "reason": "Could not parse json"})
            return
        if not protocol.verify_command(cmd):
            session.send({"success": False, "reason": "Malformed json message"})
            return
        try:
            self._dispatch(session, cmd)
        except Exception:
            logger.exception("error handling %r from %s", cmd.get("command"), session.name)
            session.send({"success": False, "reason": "Internal exception"})

    def _dispatch(self, session: Session, cmd: Dict[str, Any]) -> None:
        command = cmd["command"]
        if command == "subscribe":
            session.send({"success": True})
            self.broker.subscribe(
                session,
                cmd["topic"],
                last_seen=cmd.get("last_seen", -1),
                replay=cmd.get("cache", True),
            )
        elif command == "unsubscribe":
            if self.broker.unsubscribe(session, cmd["topic"]):
                session.send({"success": True})
            else:
                session.send({"success": False, "reason": "Not subscribed to that topic"})
        elif command == "send":
            self.broker.publish(cmd)
            session.send({"success": True})
