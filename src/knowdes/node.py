"""Storage node: one process per machine with a replica of every shard (design plan section 6).

The node listens on one TCP port for messages from the other nodes and from
clients and hands each message to the Raft group of its shard.

    python -m knowdes.node --config deploy/cluster.toml --id n1

A node can also start empty and get its replicas later, while the cluster
runs (#14): the leader of a shard adds it with AddReplica, it catches up from
the log and then counts as a member.

    python -m knowdes.node --id n4 --listen 127.0.0.1:7104 --empty --peer n1=127.0.0.1:7101

or without a config file

    python -m knowdes.node --id n1 --listen 127.0.0.1:7101 \\
        --peer n2=127.0.0.1:7102 --peer n3=127.0.0.1:7103
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import time
from pathlib import Path
from typing import Any

from knowdes import config, protocol
from knowdes.debug import EventLog
from knowdes.protocol import Message
from knowdes.raft import NotLeaderError, RaftGroup
from knowdes.raft.storage import MemoryStorage, SqliteStorage, open_database
from knowdes.store import ShardStore

# Timeout for one message to another node. A heartbeat interval is 50 ms.
PEER_TIMEOUT = 0.1
# How long the coordinator looks for the leader of a participant shard (#12).
TX_PATIENCE = 2.0
# A participant whose transaction stays prepared this long asks the coordinator shard
# for the decision. Longer than a coordinator needs to collect the votes, so in the
# normal case the Commit or Abort arrives first.
TX_RECOVERY_AFTER = 3.0
TX_RECOVERY_INTERVAL = 0.25
# Every node checks this often whether it leads more shards than its share. A
# leader keeps a shard at least SPREAD_AFTER seconds before it hands it on, so
# the leaders do not move while an election or a comeback is still going on.
SPREAD_INTERVAL = 1.0
SPREAD_AFTER = 2.0
# A peer that answered within this time counts as up. The leader asks every 50 ms,
# so a peer paused or killed a moment ago drops out after six missed heartbeats and
# gets no transfer that would stop the writes of the shard for an election timeout.
SPREAD_ALIVE = 0.3
# Ops a transaction may write: facts and reverse edges.
TX_FACT_OPS = ("put", "delete", "rput", "rdelete")
# Most names per field a Values reply carries.
VALUES_LIMIT = 2000
# Listen addresses that mean "every interface" and never reach a particular node.
WILDCARD_HOSTS = ("0.0.0.0", "::", "")


class StorageNode:
    def __init__(
        self,
        node_id: str,
        addresses: dict[str, tuple[str, int]],
        shards: int = 3,
        data_dir: Path | None = None,
        empty: bool = False,
        bind: str | None = None,
    ) -> None:
        self.id = node_id
        # The host the server listens on. The address in self.addresses is the one the
        # other nodes and clients reach this node at, and it goes into config entries.
        self.bind = bind
        self.addresses = addresses
        self.shards = shards
        self.members = sorted(addresses)
        # Without a data directory nothing survives a restart, which suits some tests.
        self.db = open_database(data_dir / f"{node_id}.db") if data_dir else None
        self.events = EventLog(node_id, data_dir / f"{node_id}-events.log" if data_dir else None)
        self.stores: dict[int, ShardStore] = {}
        self.groups: dict[int, RaftGroup] = {}
        self.started = False
        # An empty node waits until a leader adds it to a shard (#14). It does not
        # know the members yet, the log it receives tells it.
        for s in [] if empty else range(shards):
            self.add_group(s, self.members)
        self.server: asyncio.Server | None = None
        # Fault injection through Control messages, for the console and the tests.
        self.paused = False
        self.isolated: set[str] = set()
        # Recovery of prepared transactions (#12): when this node first saw each one open.
        self.open_since: dict[tuple[int, str], float] = {}
        self.recovery: asyncio.Task | None = None
        self.spreading: asyncio.Task | None = None

    def add_group(self, shard: int, members: list[str]) -> RaftGroup:
        self.stores[shard] = store = ShardStore()
        group = RaftGroup(
            shard,
            self.id,
            members,
            self.send,
            apply=lambda index, command: store.apply(command),
            storage=SqliteStorage(self.db, shard) if self.db else MemoryStorage(),
            emit=self.events.emit,
            on_config=self.learn_addresses,
        )
        self.groups[shard] = group
        if self.started:
            group.start()
        return group

    def group_for(self, m: Message) -> RaftGroup | None:
        """The replica a Raft message is for. A leader that added this node creates it."""
        shard = m.get("shard")
        if shard in self.groups:
            return self.groups[shard]
        if isinstance(shard, int) and 0 <= shard < self.shards:
            return self.add_group(shard, [])
        return None

    def learn_addresses(self, members: list[str], addresses: dict[str, list]) -> None:
        for node, address in addresses.items():
            # Older config entries could carry a listen address like 0.0.0.0, which
            # would make this node send to itself instead of to that node.
            if node != self.id and address[0] not in WILDCARD_HOSTS:
                self.addresses[node] = (address[0], int(address[1]))

    async def send(self, peer: str, msg: Message) -> Message | None:
        """Send to another node. A node that does not answer in time counts as gone."""
        if self.paused or peer in self.isolated or peer not in self.addresses:
            return None
        msg = {**msg, "sender": self.id}
        try:
            return await protocol.request(self.addresses[peer], msg, PEER_TIMEOUT)
        except (OSError, TimeoutError, ValueError, json.JSONDecodeError):
            return None

    async def start(self) -> None:
        host, port = self.addresses[self.id]
        self.server = await asyncio.start_server(
            self._serve, self.bind or host, port, limit=protocol.LINE_LIMIT
        )
        self.started = True
        for group in self.groups.values():
            group.start()
        self.recovery = asyncio.create_task(self.recover_loop())
        self.spreading = asyncio.create_task(self.spread_loop())

    async def stop(self) -> None:
        for task in (self.recovery, self.spreading):
            if task is not None:
                task.cancel()
        for group in self.groups.values():
            await group.stop()
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()
        if self.db is not None:
            self.db.close()
        self.events.close()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = await reader.readline()
            if not line:
                return
            msg = protocol.decode(line)
            if msg["type"] == "Subscribe":
                await self.stream_events(msg, reader, writer)
                return
            reply = await self.handle(msg)
            if reply is not None:
                writer.write(protocol.encode(reply))
                await writer.drain()
        except (ValueError, json.JSONDecodeError) as err:
            writer.write(protocol.encode({"type": "Error", "error": str(err)}))
            await writer.drain()
        except OSError:
            pass
        finally:
            writer.close()

    async def stream_events(
        self, m: Message, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Push every event to the subscriber until it closes the connection."""
        queue = self.events.subscribe(m.get("shards"))
        closed = asyncio.create_task(reader.read())
        try:
            writer.write(protocol.encode({"type": "Subscribed", "node": self.id}))
            await writer.drain()
            while True:
                next_event = asyncio.create_task(queue.get())
                done, _ = await asyncio.wait(
                    {next_event, closed}, return_when=asyncio.FIRST_COMPLETED
                )
                if closed in done:
                    next_event.cancel()
                    return
                writer.write(protocol.encode(next_event.result()))
                await writer.drain()
        finally:
            closed.cancel()
            self.events.unsubscribe(queue)

    async def handle(self, m: Message) -> Message | None:
        kind = m["type"]
        if kind == "Control" and m.get("action") == "transfer":
            return await self.transfer(m)
        if kind in ("AddReplica", "RemoveReplica"):
            return await self.change_replicas(m)
        if kind == "Control":
            return self.control(m)
        if kind == "Status":
            return self.status()
        # Look like a crashed node or a cut link: no answer at all.
        if self.paused or m.get("sender") in self.isolated:
            return None
        if kind in ("RequestVote", "AppendEntries", "TimeoutNow"):
            group = self.group_for(m)
            if group is None:
                return {"type": "Error", "error": "unknown shard"}
            if kind == "RequestVote":
                return group.on_request_vote(m)
            if kind == "AppendEntries":
                return group.on_append_entries(m)
            return group.on_timeout_now(m)
        if kind in ("Put", "Delete", "BatchPut"):
            return await self.write(m)
        if kind == "TxWrite":
            return await self.coordinate(m)
        if kind in ("Prepare", "Commit", "Abort"):
            return await self.participate(m)
        if kind == "TxStatus":
            return await self.tx_status(m)
        if kind == "Get":
            return await self.get(m)
        if kind == "Values":
            return self.values(m)
        return {"type": "Error", "error": f"unknown message type {kind}"}

    async def write(self, m: Message) -> Message:
        """A client write. Until the router exists (#7) the client names the shard itself."""
        group = self.groups.get(m.get("shard"))
        if group is None:
            return {"type": "Error", "id": m.get("id"), "error": "unknown shard"}
        try:
            command = write_command(m)
        except (KeyError, TypeError, ValueError) as err:
            return {"type": "Error", "id": m.get("id"), "error": f"bad write: {err}"}
        try:
            index = await group.propose(command)
        except NotLeaderError as err:
            return self.redirect(m, err.leader)
        except TimeoutError:
            return {"type": "Error", "id": m.get("id"), "error": "not committed in time"}
        return {"type": "Reply", "id": m.get("id"), "ok": True, "index": index}

    def values(self, m: Message) -> Message:
        """Names stored on this node, for the suggestions in the console's query fields.

        Read from the local replicas without asking a leader, so a newest write may be
        missing. That is enough for suggestions.
        """
        limit = max(1, min(int(m.get("limit") or VALUES_LIMIT), VALUES_LIMIT))
        found: dict[str, set[str]] = {"s": set(), "p": set(), "o": set()}
        for store in self.stores.values():
            for field, names in store.values(limit).items():
                found[field].update(names)
        values = {field: sorted(names)[:limit] for field, names in found.items()}
        return {"type": "Reply", "id": m.get("id"), "ok": True, "values": values}

    async def get(self, m: Message) -> Message:
        """Edges of one node in both directions, at one of two read levels (#10).

        read "leader": only the leader answers, after ReadIndex has confirmed that a
        majority still follows it, so the answer contains every committed write.
        read "follower": any replica answers from what it has applied. It may miss
        the newest writes, the reply says up to which log index it is.
        """
        group = self.groups.get(m.get("shard"))
        if group is None:
            return {"type": "Error", "id": m.get("id"), "error": "unknown shard"}
        level = m.get("read", "leader")
        if level == "leader":
            try:
                await group.read_index()
            except NotLeaderError as err:
                return self.redirect(m, err.leader)
            except TimeoutError:
                return {"type": "Error", "id": m.get("id"), "error": "leadership not confirmed"}
        elif level != "follower":
            return {"type": "Error", "id": m.get("id"), "error": f"unknown read level {level}"}
        store = self.stores[m["shard"]]
        return {
            "type": "Reply",
            "id": m.get("id"),
            "ok": True,
            "node": self.id,
            "read": level,
            "applied": group.last_applied,
            "facts": store.get(m["s"]),
            "incoming": store.incoming(m["s"]),
        }

    # Two-phase commit (#12, design plan section 3.3). The coordinator is the leader
    # of one shard, usually the shard of the subject, not the router. Prepare, the
    # decision and its outcome are entries in the Raft logs, so a new leader can
    # finish a transaction the old one started and the router stays stateless.

    async def coordinate(self, m: Message) -> Message:
        """TxWrite: write facts on several shards, on all of them or on none."""
        group = self.groups.get(m.get("shard"))
        if group is None:
            return {"type": "Error", "id": m.get("id"), "error": "unknown shard"}
        if not group.is_leader():
            return self.redirect(m, group.leader)
        try:
            tx = str(m["tx"])
            writes = {int(w["shard"]): [tx_fact(f) for f in w["facts"]] for w in m["writes"]}
        except (KeyError, TypeError, ValueError) as err:
            return {"type": "Error", "id": m.get("id"), "error": f"bad transaction: {err}"}
        if any(not 0 <= shard < self.shards for shard in writes):
            return {"type": "Error", "id": m.get("id"), "error": "unknown shard"}
        # The facts of this shard come with the decision, only the others prepare.
        # A write whose facts are all on this shard is a single log entry.
        local = writes.pop(group.shard, [])
        participants = sorted(writes)
        replies = await asyncio.gather(
            *(
                self.ask_leader(
                    shard,
                    {
                        "type": "Prepare",
                        "tx": tx,
                        "facts": writes[shard],
                        "coordinator": group.shard,
                    },
                )
                for shard in participants
            )
        )
        votes = {
            shard: bool(r and r.get("vote")) for shard, r in zip(participants, replies, strict=True)
        }
        decision = "commit" if all(votes.values()) else "abort"
        record = {
            "op": "decide",
            "tx": tx,
            "decision": decision,
            "participants": participants,
            "facts": local if decision == "commit" else [],
        }
        try:
            index = await group.propose(record)
        except NotLeaderError as err:
            # Not decided here, so every participant still waits. The client may retry.
            return self.redirect(m, err.leader)
        except TimeoutError:
            return {"type": "Error", "id": m.get("id"), "error": "decision not committed"}
        # A decision once in the log is final, the store keeps the first one.
        decided = self.stores[group.shard].decision(tx)
        decision = decided["decision"]
        if local:
            votes[group.shard] = decided.get("local_vote", True)
            self.events.emit("prepare", group.shard, tx=tx, vote=votes[group.shard])
        self.events.emit("decide", group.shard, tx=tx, decision=decision, votes=votes)
        if local:
            state = "committed" if decision == "commit" else "aborted"
            self.events.emit(f"tx {state}", group.shard, tx=tx)
        kind = "Commit" if decision == "commit" else "Abort"
        acks = await asyncio.gather(
            *(self.ask_leader(shard, {"type": kind, "tx": tx}) for shard in participants)
        )
        # A participant that did not answer keeps the transaction open. It learns
        # the decision later from the coordinator shard (#12, recovery).
        pending = [
            shard for shard, a in zip(participants, acks, strict=True) if not (a and a.get("ok"))
        ]
        return {
            "type": "Reply",
            "id": m.get("id"),
            "ok": True,
            "tx": tx,
            "decision": decision,
            "votes": {str(k): v for k, v in sorted(votes.items())},
            "index": index,
            "pending": pending,
        }

    async def participate(self, m: Message) -> Message:
        """Prepare, Commit or Abort at the leader of a participant shard."""
        group = self.groups.get(m.get("shard"))
        if group is None:
            return {"type": "Error", "error": "unknown shard"}
        tx = str(m.get("tx"))
        if m["type"] == "Prepare":
            command: Message = {
                "op": "prepare",
                "tx": tx,
                "facts": list(m.get("facts", [])),
                "coordinator": m.get("coordinator"),
            }
        else:
            command = {"op": m["type"].lower(), "tx": tx}
        try:
            await group.propose(command)
        except NotLeaderError as err:
            return self.redirect(m, err.leader)
        except TimeoutError:
            return {"type": "Error", "error": "not committed in time"}
        state = self.stores[group.shard].transaction(tx)
        if m["type"] == "Prepare":
            vote = state == "prepared"
            self.events.emit("prepare", group.shard, tx=tx, vote=vote)
            return {"type": "Vote", "ok": True, "shard": group.shard, "tx": tx, "vote": vote}
        self.events.emit(f"tx {state}", group.shard, tx=tx)
        return {"type": "Ack", "ok": True, "shard": group.shard, "tx": tx, "state": state}

    async def tx_status(self, m: Message) -> Message:
        """TxStatus at the coordinator shard: the decision, abort if none was made.

        A participant asks when its transaction stays prepared, because the
        coordinator crashed before or after deciding. Without a decision in the log
        the coordinator shard decides abort itself. The first decision in the log is
        final, so a coordinator that comes back with commit gets abort as well.
        """
        group = self.groups.get(m.get("shard"))
        if group is None:
            return {"type": "Error", "error": "unknown shard"}
        if not group.is_leader():
            return self.redirect(m, group.leader)
        tx = str(m.get("tx"))
        store = self.stores[group.shard]
        if store.decision(tx) is None:
            record = {"op": "decide", "tx": tx, "decision": "abort", "participants": []}
            try:
                await group.propose(record)
            except NotLeaderError as err:
                return self.redirect(m, err.leader)
            except TimeoutError:
                return {"type": "Error", "error": "decision not committed"}
            self.events.emit("decide", group.shard, tx=tx, decision="abort", recovered=True)
        decision = store.decision(tx)["decision"]
        return {"type": "Decision", "ok": True, "tx": tx, "decision": decision}

    async def spread_loop(self) -> None:
        """Hand shards on while this node leads clearly more of them than another.

        Every node replicates every shard, so the elections after a start or a crash
        often put several leaders on one node, which then does the work of all of
        them while the others wait (#14). Each node counts the leaders as it sees
        them and moves one shard at a time to a node that is up and leads at least
        two fewer, with the same TimeoutNow transfer as placement.balance. That
        condition gets smaller with every move, so two nodes never pass a shard back
        and forth.
        """
        while True:
            await asyncio.sleep(SPREAD_INTERVAL)
            if self.paused:
                continue
            with contextlib.suppress(NotLeaderError, ValueError):
                await self.spread_once()

    async def spread_once(self) -> bool:
        count = dict.fromkeys(self.addresses, 0)
        for group in self.groups.values():
            if group.leader in count:
                count[group.leader] += 1
        now = time.monotonic()
        mine = sorted(
            (s for s, g in self.groups.items() if g.is_leader()),
            key=lambda s: self.groups[s].leader_since,
        )
        for shard in mine:
            group = self.groups[shard]
            if now - group.leader_since < SPREAD_AFTER:
                continue
            alive = [
                p
                for p in group.peers
                if p not in self.isolated and now - group.answered.get(p, 0.0) < SPREAD_ALIVE
            ]
            target = min(alive, key=lambda p: (count.get(p, 0), p), default=None)
            if target is not None and count.get(target, 0) + 2 <= count[self.id]:
                self.events.emit("spread", shard, target=target)
                return await group.transfer(target)
        return False

    async def recover_loop(self) -> None:
        """Finish transactions whose coordinator did not send Commit or Abort."""
        loop = asyncio.get_running_loop()
        while True:
            await asyncio.sleep(TX_RECOVERY_INTERVAL)
            if self.paused:
                continue
            now = loop.time()
            seen = set()
            for shard, group in list(self.groups.items()):
                if not group.is_leader():
                    continue
                store = self.stores[shard]
                for tx in store.open_transactions():
                    coordinator = store.coordinator(tx)
                    if coordinator is None:
                        continue
                    key = (shard, tx)
                    seen.add(key)
                    since = self.open_since.setdefault(key, now)
                    if now - since >= TX_RECOVERY_AFTER:
                        await self.resolve(shard, tx, coordinator)
            self.open_since = {k: v for k, v in self.open_since.items() if k in seen}

    async def resolve(self, shard: int, tx: str, coordinator: int) -> None:
        reply = await self.ask_leader(coordinator, {"type": "TxStatus", "tx": tx})
        if reply is None:
            return
        kind = "Commit" if reply["decision"] == "commit" else "Abort"
        done = await self.participate({"type": kind, "shard": shard, "tx": tx})
        if done.get("ok"):
            self.events.emit("recovered", shard, tx=tx, decision=reply["decision"])

    async def ask_leader(self, shard: int, msg: Message) -> Message | None:
        """Send to the leader of a shard, this node included. None if none answers in time."""
        msg = {**msg, "shard": shard}
        loop = asyncio.get_running_loop()
        end = loop.time() + TX_PATIENCE
        hint = self.groups[shard].leader if shard in self.groups else None
        tried = 0
        while loop.time() < end:
            order = sorted(self.addresses)
            node = hint or order[tried % len(order)]
            tried += 1
            hint = None
            if node == self.id:
                reply = await self.handle(msg) if shard in self.groups else None
            else:
                reply = await self.call_peer(node, msg)
            if reply is None:
                await asyncio.sleep(0.05)
                continue
            if reply.get("type") == "Redirect":
                if reply.get("address") and reply.get("leader") not in self.addresses:
                    self.addresses[reply["leader"]] = tuple(reply["address"])
                hint = reply.get("leader")
                if hint is None:
                    await asyncio.sleep(0.05)
                continue
            if reply.get("ok"):
                return reply
            await asyncio.sleep(0.05)
        return None

    async def call_peer(self, peer: str, msg: Message) -> Message | None:
        """Like send, but with time for a Raft round at the other end."""
        if self.paused or peer in self.isolated or peer not in self.addresses:
            return None
        try:
            return await protocol.request(self.addresses[peer], {**msg, "sender": self.id}, 1.5)
        except (OSError, TimeoutError, ValueError, json.JSONDecodeError):
            return None

    def redirect(self, m: Message, leader: str | None) -> Message:
        """Name the leader, with its address, as a client may not know a node added later."""
        reply: Message = {"type": "Redirect", "id": m.get("id"), "leader": leader}
        if leader in self.addresses:
            reply["address"] = list(self.addresses[leader])
        return reply

    async def change_replicas(self, m: Message) -> Message:
        """Add a node to the replicas of a shard or remove one (#14), sent to the leader."""
        group = self.groups.get(m.get("shard"))
        if group is None:
            return {"type": "Error", "error": "unknown shard"}
        node = str(m.get("node"))
        try:
            if m["type"] == "AddReplica":
                if m.get("address"):
                    self.addresses[node] = protocol.parse_address(str(m["address"]))
                if node not in self.addresses:
                    return {"type": "Error", "error": f"address of {node} unknown"}
                done = await group.add_replica(node, self.addresses)
            else:
                done = await group.remove_replica(node, self.addresses)
        except NotLeaderError as err:
            return self.redirect(m, err.leader)
        except (ValueError, TimeoutError) as err:
            return {"type": "Error", "error": str(err) or "not committed in time"}
        return {"type": "ControlReply", "ok": done, "shard": group.shard, "members": group.members}

    async def transfer(self, m: Message) -> Message:
        """Hand the leadership of one shard to another node (#14), sent to the leader."""
        group = self.groups.get(m.get("shard"))
        if group is None:
            return {"type": "Error", "error": "unknown shard"}
        try:
            done = await group.transfer(str(m.get("target")))
        except NotLeaderError as err:
            return {"type": "Redirect", "leader": err.leader}
        except ValueError as err:
            return {"type": "Error", "error": str(err)}
        return {"type": "ControlReply", "ok": done, "shard": group.shard, "leader": group.leader}

    def control(self, m: Message) -> Message:
        """Pause or resume the node, cut or heal its links to other nodes."""
        action = m.get("action")
        peers = set(m.get("peers") or self.addresses) - {self.id}
        if action == "pause":
            self.paused = True
        elif action == "resume":
            self.paused = False
            for group in self.groups.values():
                group.reset_election_timer()
        elif action == "isolate":
            self.isolated |= peers
        elif action == "heal":
            self.isolated -= peers
        else:
            return {"type": "Error", "error": f"unknown control action {action}"}
        for group in self.groups.values():
            group.paused = self.paused
        self.events.emit(action, peers=sorted(peers) if action in ("isolate", "heal") else None)
        return {
            "type": "ControlReply",
            "ok": True,
            "paused": self.paused,
            "isolated": sorted(self.isolated),
        }

    def status(self) -> Message:
        return {
            "type": "Status",
            "node": self.id,
            "paused": self.paused,
            "isolated": sorted(self.isolated),
            "shards": [g.status() for g in self.groups.values()],
            # Every node this one knows, so the gateway also finds a node that joined later.
            "addresses": {n: list(a) for n, a in sorted(self.addresses.items())},
        }


def write_command(m: Message) -> Message:
    """The log entry for a client write.

    A fact from a source system carries the source's version (for Sisu the
    modification ordinal). The store then ignores repeated and older versions.
    """
    if m["type"] == "BatchPut":
        return {"op": "batch", "facts": [fact_command(f.get("op", "put"), f) for f in m["facts"]]}
    return fact_command(m["type"].lower(), m)


def tx_fact(f: Any) -> Message:
    """One fact of a transaction, as the log entry the participant applies on commit."""
    if f["op"] not in TX_FACT_OPS:
        raise ValueError(f"a transaction writes {TX_FACT_OPS}, not {f['op']}")
    command = {"op": f["op"], "s": str(f["s"]), "p": str(f["p"]), "o": str(f["o"])}
    if f.get("version") is not None:
        command["version"] = int(f["version"])
    return command


def fact_command(op: str, m: Message) -> Message:
    # A reverse edge lives on the shard of its object (#6).
    if m.get("reverse"):
        op = "r" + op
    command = {"op": op, "s": str(m["s"]), "p": str(m["p"]), "o": str(m["o"])}
    if m.get("version") is not None:
        command["version"] = int(m["version"])
    return command


def main() -> None:
    parser = argparse.ArgumentParser(description="Run one knowdes storage node.")
    parser.add_argument("--id", required=True)
    parser.add_argument("--config", type=Path, help="cluster config, see deploy/")
    parser.add_argument("--listen", help="host:port of this node")
    parser.add_argument("--peer", action="append", default=[], help="id=host:port")
    parser.add_argument("--shards", type=int)
    parser.add_argument("--data-dir", type=Path, help="keep term, vote and log here")
    parser.add_argument("--empty", action="store_true", help="start without replicas (#14)")
    args = parser.parse_args()

    if args.config:
        cluster = config.load(args.config)
        if args.id not in cluster.nodes:
            parser.error(f"{args.id} is not in {args.config}")
        addresses = dict(cluster.nodes)
        shards = args.shards or cluster.shards
        data_dir = args.data_dir or cluster.data_dir
    else:
        if not args.listen:
            parser.error("give --config or --listen")
        addresses = {args.id: protocol.parse_address(args.listen)}
        shards = args.shards or 3
        data_dir = args.data_dir
    for peer in args.peer:
        peer_id, _, address = peer.partition("=")
        addresses[peer_id] = protocol.parse_address(address)
    host, _ = addresses[args.id]
    # On a course machine listen on every interface, as the name may not resolve
    # locally. The others still learn the name from the config.
    bind = "0.0.0.0" if args.config and host not in ("127.0.0.1", "localhost") else None

    async def run() -> None:
        node = StorageNode(args.id, addresses, shards, data_dir, empty=args.empty, bind=bind)
        await node.start()
        try:
            await asyncio.Event().wait()
        finally:
            await node.stop()

    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run())


if __name__ == "__main__":
    main()
