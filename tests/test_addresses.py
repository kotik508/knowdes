"""A node that listens on another host than the one it is reached at (#14)."""

import asyncio

from cluster import free_ports

from knowdes import protocol
from knowdes.client import Client
from knowdes.node import StorageNode
from knowdes.placement import join


async def until(check, timeout=10.0):
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while not await check():
        assert loop.time() < end, "condition not reached in time"
        await asyncio.sleep(0.05)


def test_wildcard_addresses_from_old_config_entries_are_ignored():
    node = StorageNode("n1", {"n1": ("localhost", 1), "n2": ("localhost", 2)}, shards=1)
    node.learn_addresses(["n1", "n2"], {"n2": ["0.0.0.0", 7200], "n3": ["localhost", 3]})
    assert node.addresses == {
        "n1": ("localhost", 1),
        "n2": ("localhost", 2),
        "n3": ("localhost", 3),
    }


async def test_join_keeps_the_addresses_other_nodes_reach():
    # On the course machines the nodes listen on every interface. Their own address
    # went into the config entry of a join, so every node then sent to itself.
    ports = dict(zip(("n1", "n2", "n3", "n4"), free_ports(4), strict=True))
    reach = {n: ("localhost", p) for n, p in ports.items()}
    old = {n: reach[n] for n in ("n1", "n2", "n3")}
    nodes = [StorageNode(n, dict(old), shards=2, bind="127.0.0.1") for n in old]
    nodes.append(StorageNode("n4", {"n4": reach["n4"]}, shards=2, empty=True, bind="127.0.0.1"))
    for node in nodes:
        await node.start()
    try:
        client = Client(dict(old), 2)
        await client.put("course1", "room", "A111")
        replies = await join(old, 2, "n4", f"localhost:{ports['n4']}")
        assert all(r["ok"] for r in replies), replies
        for node in nodes:
            assert node.addresses == reach, (node.id, node.addresses)
        status = await protocol.request(reach["n1"], {"type": "Status"}, 2.0)
        assert {n: tuple(a) for n, a in status["addresses"].items()} == reach
        await client.put("course2", "room", "B222")

        assert (await client.get("course2")) == {"room": ["B222"]}
    finally:
        for node in nodes:
            await node.stop()
