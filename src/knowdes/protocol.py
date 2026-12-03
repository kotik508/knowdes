"""Message framing over TCP (design plan section 4).

Every message is one JSON object on one line. A request opens a connection,
sends one line and reads one line as the answer. Subscribe keeps the
connection open and the node writes one Event per line until the other side
closes it.
"""

from __future__ import annotations

import asyncio
import ipaddress
import json
import socket
import time
from typing import Any

Message = dict[str, Any]

# Large enough for AppendEntries with many entries.
LINE_LIMIT = 16 * 1024 * 1024


def encode(msg: Message) -> bytes:
    return (json.dumps(msg, separators=(",", ":")) + "\n").encode()


def decode(line: bytes) -> Message:
    msg = json.loads(line)
    if not isinstance(msg, dict) or "type" not in msg:
        raise ValueError("a message is a JSON object with a type")
    return msg


def parse_address(text: str) -> tuple[str, int]:
    host, _, port = text.rpartition(":")
    return host, int(port)


# Host name -> (IP address, when it was looked up). On the course machines a lookup
# took about 220 ms once a minute, when the cache of the resolver ran out. Looking up
# the name in every request made heartbeats miss the election timeout, so every
# minute a follower started an election. A name is now looked up once and refreshed
# in the background, while requests go on with the address they already have.
RESOLVE_EVERY = 300.0
_resolved: dict[str, tuple[str, float]] = {}
_refreshing: dict[str, asyncio.Task] = {}


def _is_ip(host: str) -> bool:
    try:
        ipaddress.ip_address(host)
    except ValueError:
        return False
    return True


async def _lookup(host: str, port: int) -> str:
    infos = await asyncio.get_running_loop().getaddrinfo(
        host, port, family=socket.AF_INET, type=socket.SOCK_STREAM
    )
    ip = infos[0][4][0]
    _resolved[host] = (ip, time.monotonic())
    return ip


async def _refresh(host: str, port: int) -> None:
    try:
        await _lookup(host, port)
    except OSError:
        pass  # keep the address we have, the next request tries again
    finally:
        _refreshing.pop(host, None)


async def resolve(host: str, port: int) -> str:
    """The IP address of host, looked up once and then refreshed in the background."""
    if _is_ip(host):
        return host
    known = _resolved.get(host)
    if known is None:
        return await _lookup(host, port)
    ip, when = known
    if time.monotonic() - when > RESOLVE_EVERY and host not in _refreshing:
        _refreshing[host] = asyncio.create_task(_refresh(host, port))
    return ip


async def request(address: tuple[str, int], msg: Message, timeout: float = 0.1) -> Message:
    """Send one message and wait for one answer. Raises OSError or TimeoutError."""
    host, port = address

    async def connect() -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        return await asyncio.open_connection(await resolve(host, port), port, limit=LINE_LIMIT)

    reader, writer = await asyncio.wait_for(connect(), timeout)
    try:
        writer.write(encode(msg))
        await writer.drain()
        line = await asyncio.wait_for(reader.readline(), timeout)
        if not line:
            raise ConnectionError("connection closed without an answer")
        return decode(line)
    finally:
        writer.close()
