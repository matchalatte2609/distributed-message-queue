"""Small asyncio client for the mqserver wire protocol."""

import asyncio
import json
from collections import deque
from typing import Any, Deque, Dict, Optional

from . import protocol


class MQError(Exception):
    """The broker rejected a command."""


class MQClient:
    """Awaitable commands plus delivered messages via get() or iteration.

    Replies and pushed messages share one TCP stream; a background task
    routes replies (objects with a "success" key) to the oldest pending
    request and queues everything else as a delivered message.
    """

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self._reader = reader
        self._writer = writer
        self._pending: Deque[asyncio.Future] = deque()
        self._messages: asyncio.Queue = asyncio.Queue()
        self._closed = False
        self._read_task = asyncio.create_task(self._read_loop())

    @classmethod
    async def connect(cls, host: str = "127.0.0.1", port: int = 7000) -> "MQClient":
        reader, writer = await asyncio.open_connection(host, port)
        return cls(reader, writer)

    async def __aenter__(self) -> "MQClient":
        return self

    async def __aexit__(self, *exc_info) -> None:
        await self.close()

    async def subscribe(
        self, topic: str, last_seen: Optional[int] = None, replay: bool = True
    ) -> None:
        cmd: Dict[str, Any] = {"command": "subscribe", "topic": topic}
        if last_seen is not None:
            cmd["last_seen"] = last_seen
        if not replay:
            cmd["cache"] = False
        await self._request(cmd)

    async def unsubscribe(self, topic: str) -> None:
        await self._request({"command": "unsubscribe", "topic": topic})

    async def publish(
        self, topic: str, msg: str, delivery: str = "all", cache: bool = True
    ) -> None:
        cmd: Dict[str, Any] = {
            "command": "send",
            "topic": topic,
            "msg": msg,
            "delivery": delivery,
        }
        if not cache:
            cmd["cache"] = False
        await self._request(cmd)

    async def get(self, timeout: Optional[float] = None) -> Dict[str, Any]:
        """Next delivered message. Raises ConnectionError once the stream ends."""
        if timeout is not None:
            item = await asyncio.wait_for(self._messages.get(), timeout)
        else:
            item = await self._messages.get()
        if item is None:
            self._messages.put_nowait(None)  # keep EOF sticky for other readers
            raise ConnectionError("connection closed by broker")
        return item

    def __aiter__(self) -> "MQClient":
        return self

    async def __anext__(self) -> Dict[str, Any]:
        try:
            return await self.get()
        except ConnectionError:
            raise StopAsyncIteration

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._read_task.cancel()
        self._messages.put_nowait(None)
        self._writer.close()
        try:
            await self._writer.wait_closed()
        except (ConnectionError, OSError):
            pass

    async def _request(self, cmd: Dict[str, Any]) -> Dict[str, Any]:
        if self._closed:
            raise ConnectionError("client is closed")
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending.append(future)
        self._writer.write(protocol.encode(cmd))
        await self._writer.drain()
        reply = await future
        if not reply.get("success"):
            raise MQError(reply.get("reason", "unknown error"))
        return reply

    async def _read_loop(self) -> None:
        try:
            while True:
                line = await self._reader.readline()
                if not line:
                    break
                line = line.strip()
                if not line:
                    continue
                obj = json.loads(line)
                if "success" in obj:
                    if self._pending:
                        future = self._pending.popleft()
                        if not future.done():
                            future.set_result(obj)
                else:
                    self._messages.put_nowait(obj)
        except (ConnectionError, OSError, json.JSONDecodeError):
            pass
        while self._pending:
            future = self._pending.popleft()
            if not future.done():
                future.set_exception(ConnectionError("connection closed by broker"))
        self._messages.put_nowait(None)
