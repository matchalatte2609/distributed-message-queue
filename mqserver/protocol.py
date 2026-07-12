"""Wire protocol: newline-delimited JSON commands over TCP.

Framing is one JSON object per line ("\\r\\n" going out, any "\\n" coming
in). LineReader enforces a maximum line length so an oversized message
produces an error reply instead of silently killing the connection.
"""

import asyncio
import json
from typing import Any, Dict, Optional

DEFAULT_MAX_LINE = 64 * 1024
_READ_CHUNK = 64 * 1024

TEMPLATES: Dict[str, Dict[str, Dict[str, Any]]] = {
    "subscribe": {
        "command": {"type": str, "required": True},
        "topic": {"type": str, "required": True},
        "last_seen": {"type": int, "required": False},
        "cache": {"type": bool, "required": False},
    },
    "unsubscribe": {
        "command": {"type": str, "required": True},
        "topic": {"type": str, "required": True},
    },
    "send": {
        "command": {"type": str, "required": True},
        "topic": {"type": str, "required": True},
        "msg": {"type": str, "required": True},
        "delivery": {"type": str, "required": True, "values": ["all", "one"]},
        "cache": {"type": bool, "required": False},
    },
}


def template_match(template: Dict[str, Dict[str, Any]], obj: Dict[str, Any]) -> bool:
    if not set(obj.keys()).issubset(template.keys()):
        return False
    for key, props in template.items():
        if props["required"] and key not in obj:
            return False
        if key not in obj:
            continue
        value = obj[key]
        if not isinstance(value, props["type"]):
            return False
        # bool is a subclass of int; don't let true/false pass as integers
        if props["type"] is int and isinstance(value, bool):
            return False
        if "values" in props and value not in props["values"]:
            return False
    return True


def verify_command(cmd: Any) -> bool:
    if not isinstance(cmd, dict):
        return False
    command = cmd.get("command")
    if not isinstance(command, str):
        return False
    template = TEMPLATES.get(command)
    return template is not None and template_match(template, cmd)


def encode(obj: Dict[str, Any]) -> bytes:
    return (json.dumps(obj) + "\r\n").encode("utf8")


class LineTooLong(Exception):
    """A line exceeded the maximum length. The line was discarded and the
    stream is positioned at the start of the next line."""


class LineReader:
    """Line framing over a StreamReader that survives oversized lines.

    StreamReader.readline() raises on lines past its limit and leaves the
    buffer unusable for line framing; this reader instead discards exactly
    the oversized line (up to and including its newline) and keeps any
    pipelined commands after it intact.
    """

    def __init__(self, reader: asyncio.StreamReader, max_line: int = DEFAULT_MAX_LINE):
        self._reader = reader
        self._max_line = max_line
        self._buffer = bytearray()
        self._eof = False

    async def readline(self) -> Optional[bytes]:
        """Return the next line without its newline, or None at EOF.

        Raises LineTooLong for a line over max_line; the next call resumes
        at the following line.
        """
        while True:
            newline = self._buffer.find(b"\n")
            if newline != -1:
                line = bytes(self._buffer[:newline])
                del self._buffer[: newline + 1]
                if len(line) > self._max_line:
                    raise LineTooLong()
                return line
            if len(self._buffer) > self._max_line:
                await self._discard_line()
                raise LineTooLong()
            if self._eof:
                if self._buffer:
                    line = bytes(self._buffer)
                    self._buffer.clear()
                    return line
                return None
            await self._fill()

    async def _fill(self) -> None:
        chunk = await self._reader.read(_READ_CHUNK)
        if not chunk:
            self._eof = True
        else:
            self._buffer.extend(chunk)

    async def _discard_line(self) -> None:
        while True:
            newline = self._buffer.find(b"\n")
            if newline != -1:
                del self._buffer[: newline + 1]
                return
            self._buffer.clear()
            if self._eof:
                return
            await self._fill()
