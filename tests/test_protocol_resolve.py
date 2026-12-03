"""Host names are looked up once and refreshed in the background."""

import asyncio

from knowdes import protocol


async def test_ip_addresses_are_not_looked_up(monkeypatch):
    async def fail(*args, **kwargs):
        raise AssertionError("no lookup for an IP address")

    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", fail)
    assert await protocol.resolve("127.0.0.1", 7100) == "127.0.0.1"


async def test_a_name_is_looked_up_once_and_refreshed_later(monkeypatch):
    calls = []
    answers = iter(["10.0.0.1", "10.0.0.2"])

    async def lookup(host, port, **kwargs):
        calls.append(host)
        return [(None, None, None, "", (next(answers), port))]

    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", lookup)
    monkeypatch.setattr(protocol, "_resolved", {})
    assert await protocol.resolve("node.example", 7100) == "10.0.0.1"
    assert await protocol.resolve("node.example", 7100) == "10.0.0.1"
    assert calls == ["node.example"]
    # Once the address is old, the request still gets it at once and the refresh
    # runs in the background.
    monkeypatch.setattr(protocol, "RESOLVE_EVERY", 0.0)
    assert await protocol.resolve("node.example", 7100) == "10.0.0.1"
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert await protocol.resolve("node.example", 7100) == "10.0.0.2"
    assert calls == ["node.example", "node.example"]


async def test_a_failed_refresh_keeps_the_old_address(monkeypatch):
    async def broken(*args, **kwargs):
        raise OSError("resolver down")

    monkeypatch.setattr(protocol, "_resolved", {"node.example": ("10.0.0.1", 0.0)})
    monkeypatch.setattr(protocol, "RESOLVE_EVERY", 0.0)
    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", broken)
    assert await protocol.resolve("node.example", 7100) == "10.0.0.1"
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert protocol._resolved["node.example"][0] == "10.0.0.1"


async def test_requests_by_name_reach_the_node():
    async def answer(reader, writer):
        msg = protocol.decode(await reader.readline())
        writer.write(protocol.encode({"type": "Reply", "echo": msg["type"]}))
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(answer, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with server:
        reply = await protocol.request(("localhost", port), {"type": "Ping"}, timeout=2)
    assert reply == {"type": "Reply", "echo": "Ping"}
