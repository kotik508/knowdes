"""Records of two-phase commit in the shard store (#12)."""

from knowdes.store import ShardStore

FACT = {"op": "put", "s": "CSM13001", "p": "teacher", "o": "niklander"}
REVERSE = {"op": "rput", "s": "CSM13001", "p": "teacher", "o": "niklander"}


def prepare(tx, *facts):
    return {"op": "prepare", "tx": tx, "facts": list(facts)}


def test_prepared_facts_appear_only_after_commit():
    store = ShardStore()
    store.apply(prepare("t1", FACT))
    assert store.transaction("t1") == "prepared"
    assert store.get("CSM13001") == {}
    assert store.open_transactions() == ["t1"]
    store.apply({"op": "commit", "tx": "t1"})
    assert store.get("CSM13001") == {"teacher": ["niklander"]}
    assert store.transaction("t1") == "committed"
    assert store.open_transactions() == []


def test_abort_drops_the_facts_and_frees_the_lock():
    store = ShardStore()
    store.apply(prepare("t1", FACT))
    store.apply({"op": "abort", "tx": "t1"})
    assert store.get("CSM13001") == {}
    assert store.transaction("t1") == "aborted"
    store.apply(prepare("t2", FACT))
    assert store.transaction("t2") == "prepared"


def test_second_transaction_on_a_locked_fact_is_refused():
    store = ShardStore()
    store.apply(prepare("t1", FACT))
    store.apply(prepare("t2", {**FACT, "op": "delete"}))
    assert store.transaction("t2") == "refused"
    # A refused transaction never writes, even if a commit for it arrives.
    store.apply({"op": "commit", "tx": "t2"})
    store.apply({"op": "commit", "tx": "t1"})
    assert store.get("CSM13001") == {"teacher": ["niklander"]}


def test_other_facts_of_the_same_node_do_not_wait():
    store = ShardStore()
    store.apply(prepare("t1", FACT))
    store.apply(prepare("t2", {**FACT, "o": "su"}))
    store.apply(prepare("t3", {**REVERSE, "s": "DATA11001"}))
    store.apply(prepare("t4", REVERSE))
    assert [store.transaction(t) for t in ("t1", "t2", "t3", "t4")] == ["prepared"] * 4
    for t in ("t1", "t2", "t3", "t4"):
        store.apply({"op": "commit", "tx": t})
    assert store.get("CSM13001") == {"teacher": ["niklander", "su"]}
    assert store.incoming("niklander") == {"teacher": ["CSM13001", "DATA11001"]}


def test_reverse_edge_locks_its_edge():
    store = ShardStore()
    store.apply(prepare("t1", REVERSE))
    store.apply(prepare("t2", {**REVERSE, "op": "rdelete"}))
    assert store.transaction("t2") == "refused"
    store.apply({"op": "commit", "tx": "t1"})
    assert store.incoming("niklander") == {"teacher": ["CSM13001"]}


def test_repeated_records_change_nothing():
    store = ShardStore()
    store.apply(prepare("t1", FACT))
    store.apply(prepare("t1", {**FACT, "o": "other"}))
    store.apply({"op": "commit", "tx": "t1"})
    store.apply({"op": "commit", "tx": "t1"})
    store.apply({"op": "abort", "tx": "t1"})
    assert store.get("CSM13001") == {"teacher": ["niklander"]}
    assert store.transaction("t1") == "committed"


def test_decision_before_prepare_blocks_a_late_prepare():
    store = ShardStore()
    store.apply({"op": "abort", "tx": "t1"})
    store.apply(prepare("t1", FACT))
    assert store.transaction("t1") == "aborted"
    assert store.open_transactions() == []


def test_first_decision_of_the_coordinator_is_final():
    store = ShardStore()
    store.apply({"op": "decide", "tx": "t1", "decision": "commit", "participants": [0, 2]})
    store.apply({"op": "decide", "tx": "t1", "decision": "abort", "participants": [0]})
    assert store.decision("t1") == {"decision": "commit", "participants": [0, 2]}
    assert store.decision("t9") is None


def test_coordinator_facts_come_with_the_decision():
    store = ShardStore()
    decide = {"op": "decide", "tx": "t1", "decision": "commit", "participants": [2]}
    store.apply({**decide, "facts": [FACT]})
    assert store.get("CSM13001") == {"teacher": ["niklander"]}
    assert store.decision("t1")["local_vote"] is True


def test_a_locked_coordinator_fact_turns_the_decision_into_abort():
    store = ShardStore()
    store.apply(prepare("t1", {**FACT, "op": "delete"}))
    decide = {"op": "decide", "tx": "t2", "decision": "commit", "participants": [2]}
    store.apply({**decide, "facts": [FACT]})
    assert store.decision("t2")["decision"] == "abort"
    assert store.decision("t2")["local_vote"] is False
    assert store.get("CSM13001") == {}


def test_coordinator_facts_after_a_recovered_abort_stay_out():
    store = ShardStore()
    store.apply({"op": "decide", "tx": "t1", "decision": "abort", "participants": []})
    decide = {"op": "decide", "tx": "t1", "decision": "commit", "participants": [2]}
    store.apply({**decide, "facts": [FACT]})
    assert store.decision("t1")["decision"] == "abort"
    assert store.get("CSM13001") == {}
