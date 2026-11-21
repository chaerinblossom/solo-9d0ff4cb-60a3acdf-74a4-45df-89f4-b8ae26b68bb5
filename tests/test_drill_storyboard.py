"""Storyboard for the logical-slot long-transaction drill.

Mirrors the documented /docs flow: start the drill with one unsubscribed
active logical slot, keep a long transaction open, confirm another
transaction while the long one runs, then roll the long transaction back and
watch the restart point catch up.
"""

from __future__ import annotations

from app.lsn import parse_lsn


def test_drill_story_long_txn_holds_wal_then_abort_releases(demo):
    # 0. start: one active logical slot, no subscription, both positions at
    #    the current WAL boundary
    start = demo.post("/api/drill/start").json()
    boundary = demo.get("/api/cluster").json()["wal_boundary_lsn"]
    assert start["slot"]["restart_lsn"] == boundary
    assert start["slot"]["confirmed_flush_lsn"] == boundary
    assert start["slot"]["subscriptions"] == []

    # 1. long transaction begins (first change), then a short one begins too
    demo.post("/api/drill/transactions/1001/change", json={"xid": "1001"})
    demo.post("/api/drill/transactions/1002/change", json={"xid": "1002"})

    # 2. the short transaction commits; the long one stays open
    demo.post("/api/drill/transactions/1002/commit", json={"xid": "1002"})
    state = demo.get("/api/drill").json()
    commit_1002 = next(t for t in state["transactions"] if t["xid"] == "1002")["commit_lsn"]

    # 3. subscriber confirms the short txn while the long txn is still running
    ack = demo.post(
        "/api/drill/feedback", json={"confirmed_flush_lsn": commit_1002}
    ).json()
    restart_while_open = parse_lsn(ack["slot"]["restart_lsn"])
    flush = parse_lsn(ack["slot"]["confirmed_flush_lsn"])
    assert restart_while_open < flush
    assert [x["xid"] for x in ack["retention"]["blocking_xacts"]] == ["1001"]

    # the same retention start shows up in the inventory and in a preview
    inventory = demo.get("/api/inventory").json()
    drill_slot = next(s for s in inventory["slots"] if s["name"] == "slot_drill")
    assert parse_lsn(drill_slot["occupancy"]["retention_lsn"]) == restart_while_open
    assert [x["xid"] for x in drill_slot["drill"]["blocking_xacts"]] == ["1001"]
    preview = demo.post("/api/previews", json={"slot_names": ["slot_drill"]}).json()
    plan_slot = next(s for s in preview["plan"]["slots"] if s["name"] == "slot_drill")
    assert parse_lsn(plan_slot["restart_lsn"]) == restart_while_open

    # 4. roll the long transaction back: it stops pinning WAL immediately
    rolled = demo.post("/api/drill/transactions/1001/abort", json={"xid": "1001"}).json()
    assert rolled["retention"]["blocking_xacts"] == []
    assert parse_lsn(rolled["slot"]["restart_lsn"]) == flush

    # 5. finish and confirm the slot is gone and a fresh drill can start
    assert demo.post("/api/drill/finish").status_code == 200
    assert demo.get("/api/drill").json() == {"active": False}
