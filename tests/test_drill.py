"""Tests for the logical-slot long-transaction drill."""

from __future__ import annotations

import pytest

from app.analysis import compute_drill_retention
from app.lsn import format_lsn, parse_lsn


# ---------------------------------------------------------------------------
# Pure retention rule
# ---------------------------------------------------------------------------


def _xact(xid, status, first, commit=None):
    return {
        "xid": xid,
        "status": status,
        "first_change_lsn": first,
        "commit_lsn": commit,
    }


def test_retention_min_of_feedback_and_open_and_unconfirmed_committed():
    xacts = [
        _xact("100", "committed", 100, commit=500),  # confirmed already
        _xact("101", "committed", 200, commit=900),  # committed, not confirmed
        _xact("102", "open", 300),
        _xact("103", "aborted", 150),                # aborts never pin
    ]
    result = compute_drill_retention(xacts, confirmed_flush_lsn=600, boundary=1000)
    assert result["restart_lsn"] == 200
    assert [c["xid"] for c in result["blocking_xacts"]] == ["101"]
    assert {c["xid"] for c in result["retention_candidates"]} == {"101", "102"}
    assert result["open_count"] == 1
    assert result["unconfirmed_committed_count"] == 1


def test_retention_falls_back_to_feedback_when_no_pinning_xact():
    xacts = [
        _xact("100", "committed", 100, commit=400),
        _xact("101", "aborted", 50),
    ]
    result = compute_drill_retention(xacts, confirmed_flush_lsn=800, boundary=900)
    assert result["restart_lsn"] == 800
    assert result["blocking_xacts"] == []
    assert result["retention_candidates"] == []
    assert result["retained_bytes"] == 100


def test_open_xact_pins_even_when_feedback_is_ahead():
    result = compute_drill_retention(
        [_xact("200", "open", 1000)], confirmed_flush_lsn=2000, boundary=3000
    )
    assert result["restart_lsn"] == 1000
    assert result["blocking_xacts"][0]["xid"] == "200"


# ---------------------------------------------------------------------------
# API-level drill lifecycle
# ---------------------------------------------------------------------------


def start(client):
    return client.post("/api/drill/start")


def change(client, xid, note=None):
    return client.post(f"/api/drill/transactions/{xid}/change", json={"xid": xid, "note": note})


def commit(client, xid, note=None):
    return client.post(f"/api/drill/transactions/{xid}/commit", json={"xid": xid, "note": note})


def abort(client, xid, note=None):
    return client.post(f"/api/drill/transactions/{xid}/abort", json={"xid": xid, "note": note})


def feedback(client, lsn, note=None):
    return client.post("/api/drill/feedback", json={"confirmed_flush_lsn": lsn, "note": note})


def test_start_creates_single_active_unbound_slot_at_boundary(demo):
    boundary = demo.get("/api/cluster").json()["wal_boundary_lsn"]
    response = start(demo)
    assert response.status_code == 201, response.text
    body = response.json()
    assert body["active"] is True
    assert body["slot_name"] == "slot_drill"
    slot = body["slot"]
    assert slot["active"] is True
    assert slot["subscriptions"] == []
    assert slot["restart_lsn"] == boundary
    assert slot["confirmed_flush_lsn"] == boundary

    inventory = demo.get("/api/inventory").json()
    drill_slot = next(s for s in inventory["slots"] if s["name"] == "slot_drill")
    assert drill_slot["drill_managed"] is True
    assert drill_slot["active"] is True
    assert drill_slot["subscriptions"] == []
    assert inventory["drill"]["active"] is True


def test_cannot_start_twice(demo):
    assert start(demo).status_code == 201
    second = start(demo)
    assert second.status_code == 409
    assert second.json()["error"]["code"] == "drill_already_active"


def test_each_record_crosses_boundary_and_advances_it(demo):
    start(demo)
    before = parse_lsn(demo.get("/api/cluster").json()["wal_boundary_lsn"])
    response = change(demo, "1001")
    assert response.status_code == 201
    after_first = parse_lsn(demo.get("/api/cluster").json()["wal_boundary_lsn"])
    assert after_first > before
    xact = next(t for t in response.json()["transactions"] if t["xid"] == "1001")
    assert xact["status"] == "open"
    assert parse_lsn(xact["first_change_lsn"]) == after_first

    commit_resp = commit(demo, "1001")
    commit_lsn = parse_lsn(
        next(t for t in commit_resp.json()["transactions"] if t["xid"] == "1001")["commit_lsn"]
    )
    boundary_after_commit = parse_lsn(demo.get("/api/cluster").json()["wal_boundary_lsn"])
    assert commit_lsn == boundary_after_commit > after_first


def test_long_txn_blocks_restart_while_other_txn_confirms(demo):
    """The documented /docs scenario: long txn open, another txn fully
    committed and confirmed -- WAL is still pinned by the long txn."""
    start(demo)
    change(demo, "900")          # long transaction, first change at B+1MiB
    change(demo, "901")          # short transaction, B+2MiB
    commit(demo, "901")          # commit at B+3MiB
    state = demo.get("/api/drill").json()
    commit_lsn = next(t for t in state["transactions"] if t["xid"] == "901")["commit_lsn"]

    ack = feedback(demo, commit_lsn)
    assert ack.status_code == 200
    body = ack.json()
    # the short txn is confirmed, but the open long txn still pins restart
    assert body["retention"]["blocking_xacts"] == [
        {
            "xid": "900",
            "status": "open",
            "first_change_lsn": next(
                t for t in body["transactions"] if t["xid"] == "900"
            )["first_change_lsn"],
            "commit_lsn": None,
        }
    ]
    restart = parse_lsn(body["slot"]["restart_lsn"])
    flush = parse_lsn(body["slot"]["confirmed_flush_lsn"])
    assert restart < flush  # feedback moved ahead, restart is held back

    inventory = demo.get("/api/inventory").json()
    slot = next(s for s in inventory["slots"] if s["name"] == "slot_drill")
    assert [x["xid"] for x in slot["drill"]["blocking_xacts"]] == ["900"]
    # inventory retention and the drill document share one restart point
    assert parse_lsn(slot["occupancy"]["retention_lsn"]) == restart
    assert parse_lsn(inventory["drill"]["retention"]["restart_lsn"]) == restart


def test_abort_releases_the_long_txn(demo):
    start(demo)
    change(demo, "900")
    change(demo, "901")
    commit(demo, "901")
    state = demo.get("/api/drill").json()
    commit_lsn = next(t for t in state["transactions"] if t["xid"] == "901")["commit_lsn"]
    feedback(demo, commit_lsn)
    # while the long txn is open, restart stays pinned at its first change ...
    assert demo.get("/api/drill").json()["retention"]["blocking_xacts"][0]["xid"] == "900"

    rolled = abort(demo, "900")
    assert rolled.status_code == 201
    body = rolled.json()
    assert next(t for t in body["transactions"] if t["xid"] == "900")["status"] == "aborted"
    # ... after the rollback nothing pins WAL: restart catches up with flush
    assert body["retention"]["blocking_xacts"] == []
    assert parse_lsn(body["slot"]["restart_lsn"]) == parse_lsn(
        body["slot"]["confirmed_flush_lsn"]
    )


def test_xid_lifecycle_validation(demo):
    start(demo)
    # cannot commit/abort an unknown transaction
    assert commit(demo, "777").status_code == 404
    assert abort(demo, "777").status_code == 404

    assert change(demo, "800").status_code == 201
    # first change is one-shot
    dup = change(demo, "800")
    assert dup.status_code == 409
    assert dup.json()["error"]["code"] == "xact_exists"

    assert commit(demo, "800").status_code == 201
    again = commit(demo, "800")
    assert again.status_code == 409
    assert again.json()["error"]["code"] == "xact_not_open"
    abort_again = abort(demo, "800")
    assert abort_again.status_code == 409
    assert abort_again.json()["error"]["code"] == "xact_not_open"


def test_feedback_rules(demo):
    start(demo)
    change(demo, "1")
    change(demo, "2")
    commit(demo, "2")
    state = demo.get("/api/drill").json()
    commit_lsn = next(t for t in state["transactions"] if t["xid"] == "2")["commit_lsn"]
    boundary = parse_lsn(state["wal_boundary_lsn"])

    # must be an existing commit position, not just any LSN past the boundary
    made_up = format_lsn(boundary + 5 * 1024 * 1024)
    unknown = feedback(demo, made_up)
    assert unknown.status_code == 409
    assert unknown.json()["error"]["code"] == "feedback_unknown_commit"

    ok = feedback(demo, commit_lsn)
    assert ok.status_code == 200

    # no rewinding, and re-confirming the same LSN is rejected too
    rewind = feedback(demo, "0/0")
    assert rewind.status_code == 409
    assert rewind.json()["error"]["code"] == "feedback_no_rewind"
    same = feedback(demo, commit_lsn)
    assert same.status_code == 409
    assert same.json()["error"]["code"] == "feedback_not_advanced"


def test_original_endpoints_reject_drill_slot_and_boundary_rewind(demo):
    start(demo)
    # cannot rewrite the drill slot through the original inventory API
    patch = demo.patch("/api/slots/slot_drill", json={"active": False})
    assert patch.status_code == 409
    assert patch.json()["error"]["code"] == "drill_slot_protected"
    delete = demo.delete("/api/slots/slot_drill")
    assert delete.status_code == 409
    assert delete.json()["error"]["code"] == "drill_slot_protected"

    # cannot bind a subscription to the drill slot
    sub = demo.post(
        "/api/subscriptions",
        json={"name": "sub_evil", "slot_name": "slot_drill", "status": "online",
              "confirmed_lsn": "0/1000000"},
    )
    assert sub.status_code == 409
    assert sub.json()["error"]["code"] == "drill_slot_protected"
    sub_patch = demo.post(
        "/api/subscriptions",
        json={"name": "sub_orders_dup", "slot_name": "slot_orders", "status": "online",
              "confirmed_lsn": "0/1000000"},
    )
    assert sub_patch.status_code == 201
    rebound = demo.patch("/api/subscriptions/sub_orders_dup", json={"slot_name": "slot_drill"})
    assert rebound.status_code == 409
    assert rebound.json()["error"]["code"] == "drill_slot_protected"

    # reserved name cannot be claimed by the generic slot API
    reserved = demo.post(
        "/api/slots",
        json={"name": "slot_drill", "slot_type": "logical",
              "restart_lsn": "0/1", "confirmed_flush_lsn": "0/2"},
    )
    assert reserved.status_code == 409


def test_drill_slot_name_reserved_even_when_drill_inactive(demo):
    assert demo.get("/api/drill").json() == {"active": False}
    response = demo.post(
        "/api/slots",
        json={"name": "slot_drill", "slot_type": "logical",
              "restart_lsn": "0/1", "confirmed_flush_lsn": "0/2"},
    )
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "drill_slot_reserved"
    # drill can still claim the name itself when it starts
    assert start(demo).status_code == 201

    # boundary can only move forwards while the drill is active
    rewind = demo.put("/api/cluster", json={"wal_boundary_lsn": "0/1"})
    assert rewind.status_code == 409
    assert rewind.json()["error"]["code"] == "drill_boundary_no_rewind"
    forwards = demo.put("/api/cluster", json={"wal_boundary_lsn": "0/9000000"})
    assert forwards.status_code == 200


def test_drill_endpoints_require_active_drill(demo):
    assert demo.get("/api/drill").json() == {"active": False}
    assert change(demo, "1").status_code == 409
    assert demo.post("/api/drill/feedback", json={"confirmed_flush_lsn": "0/1"}).status_code == 409


def test_interleaved_entry_and_feedback_share_one_committed_state(demo):
    start(demo)
    change(demo, "10")
    change(demo, "11")
    commit(demo, "11")
    c11 = next(t for t in demo.get("/api/drill").json()["transactions"] if t["xid"] == "11")[
        "commit_lsn"
    ]
    feedback(demo, c11)
    change(demo, "12")
    commit(demo, "12")
    c12 = next(t for t in demo.get("/api/drill").json()["transactions"] if t["xid"] == "12")[
        "commit_lsn"
    ]
    ack = feedback(demo, c12)
    assert ack.status_code == 200

    # inventory reads the same committed state the drill endpoint wrote
    inventory = demo.get("/api/inventory").json()
    drill_slot = next(s for s in inventory["slots"] if s["name"] == "slot_drill")
    state = demo.get("/api/drill").json()
    assert drill_slot["restart_lsn"] == state["slot"]["restart_lsn"]
    assert drill_slot["confirmed_flush_lsn"] == state["slot"]["confirmed_flush_lsn"]
    # txn 10 is still open and remains the sole blocker throughout
    assert [x["xid"] for x in state["retention"]["blocking_xacts"]] == ["10"]


def test_failed_operation_leaves_state_untouched(demo):
    start(demo)
    change(demo, "10")
    before = demo.get("/api/drill").json()
    # invalid feedback must roll everything back
    resp = feedback(demo, "0/FFFFFF")
    assert resp.status_code == 409
    after = demo.get("/api/drill").json()
    assert after["slot"] == before["slot"]
    assert after["wal_boundary_lsn"] == before["wal_boundary_lsn"]
    assert after["transactions"] == before["transactions"]

    # double-start attempt also changes nothing
    assert start(demo).status_code == 409
    again = demo.get("/api/drill").json()
    assert again["transactions"] == before["transactions"]


def test_cleanup_preview_shares_retention_start_and_cannot_delete_active_drill_slot(demo):
    start(demo)
    change(demo, "10")
    inventory = demo.get("/api/inventory").json()
    drill_slot = next(s for s in inventory["slots"] if s["name"] == "slot_drill")
    assert drill_slot["eligible"] is False
    assert {r["code"] for r in drill_slot["blocking_reasons"]} >= {"slot_active", "not_disabled"}

    preview = demo.post("/api/previews", json={"slot_names": ["slot_drill"]})
    assert preview.status_code == 201
    plan = preview.json()["plan"]
    detail = next(s for s in plan["slots"] if s["name"] == "slot_drill")
    # preview uses the same retention start as the inventory (txn-pinned restart)
    assert detail["restart_lsn"] == drill_slot["restart_lsn"]

    confirm = demo.post(
        f"/api/previews/{preview.json()['id']}/confirm",
        json={"fingerprint": preview.json()["fingerprint"]},
    )
    assert confirm.status_code == 409
    assert confirm.json()["error"]["code"] == "slots_not_eligible"
    assert "slot_drill" in [s["name"] for s in demo.get("/api/inventory").json()["slots"]]


def test_drill_survives_restart(tmp_path, monkeypatch):
    """State is durable; a second process reopens the same file and continues."""
    monkeypatch.setenv("DATABASE_PATH", str(tmp_path / "drill.db"))
    monkeypatch.setenv("SEED_DEMO", "true")
    monkeypatch.setenv("ENABLE_DEMO", "true")
    from fastapi.testclient import TestClient

    from app import clock
    from app.main import app

    monkeypatch.setattr(clock, "now", lambda: 1_800_000_000)
    with TestClient(app) as first:
        first.post("/api/demo/reset")
        first.post("/api/drill/start")
        first.post("/api/drill/transactions/55/change", json={"xid": "55"})
        expected = first.get("/api/drill").json()

    with TestClient(app) as second:
        reopened = second.get("/api/drill").json()
        assert reopened["active"] is True
        assert reopened["transactions"] == expected["transactions"]
        assert reopened["slot"]["restart_lsn"] == expected["slot"]["restart_lsn"]
        # drill can continue after restart
        assert second.post("/api/drill/transactions/55/abort", json={"xid": "55"}).status_code == 201


def test_finish_requires_no_open_xacts_and_reset_clears_drill(demo):
    start(demo)
    change(demo, "10")
    blocked = demo.post("/api/drill/finish")
    assert blocked.status_code == 409
    assert blocked.json()["error"]["code"] == "drill_open_transactions"
    forced = demo.post("/api/drill/finish?force=true")
    assert forced.status_code == 200
    assert forced.json()["finished"] == "slot_drill"
    assert demo.get("/api/drill").json() == {"active": False}
    assert "slot_drill" not in [s["name"] for s in demo.get("/api/inventory").json()["slots"]]

    # demo reset also removes every drill artefact so a new drill can start
    start(demo)
    change(demo, "11")
    demo.post("/api/demo/reset")
    assert demo.get("/api/drill").json() == {"active": False}
    assert start(demo).status_code == 201


def test_finish_after_clean_abort_then_restart_is_possible(demo):
    start(demo)
    change(demo, "900")
    change(demo, "901")
    commit(demo, "901")
    c901 = next(t for t in demo.get("/api/drill").json()["transactions"] if t["xid"] == "901")[
        "commit_lsn"
    ]
    feedback(demo, c901)
    abort(demo, "900")
    assert demo.post("/api/drill/finish").status_code == 200
    # a fresh drill starts again at the current boundary
    response = start(demo)
    assert response.status_code == 201
    boundary = demo.get("/api/cluster").json()["wal_boundary_lsn"]
    assert response.json()["slot"]["restart_lsn"] == boundary
    assert response.json()["slot"]["confirmed_flush_lsn"] == boundary


def test_record_lsn_uniqueness_enforced_at_storage_layer(demo):
    from app import db as db_mod

    start(demo)
    settings = demo.app.state.settings
    conn = db_mod.connect(settings)
    try:
        db_mod.initialize(conn)
        with pytest.raises(db_mod.sqlite3.IntegrityError):
            with db_mod.transaction(conn):
                conn.execute(
                    "INSERT INTO drill_records (lsn, record_type, xid, at, note) VALUES (?, 'change', 'x', 1, NULL)",
                    (1,),
                )
                conn.execute(
                    "INSERT INTO drill_records (lsn, record_type, xid, at, note) VALUES (?, 'change', 'y', 1, NULL)",
                    (1,),
                )
    finally:
        conn.close()
    # failed insert rolled back; drill still healthy
    assert demo.get("/api/drill").json()["active"] is True


def test_inventory_revision_bumps_on_every_drill_mutation(demo):
    before_start = demo.get("/api/inventory").json()["revision"]
    start(demo)
    after_start = demo.get("/api/inventory").json()["revision"]
    assert after_start == before_start + 1
    change(demo, "10")
    assert demo.get("/api/inventory").json()["revision"] == after_start + 1
    commit(demo, "10")
    assert demo.get("/api/inventory").json()["revision"] == after_start + 2
    state = demo.get("/api/drill").json()
    lsn = next(t for t in state["transactions"] if t["xid"] == "10")["commit_lsn"]
    feedback(demo, lsn)
    assert demo.get("/api/inventory").json()["revision"] == after_start + 3


def test_drill_drift_invalidates_existing_preview(demo):
    """Drill mutations move slot positions, so an older preview fingerprint
    must be rejected on confirm (same optimistic-concurrency contract)."""
    start(demo)
    preview = demo.post("/api/previews", json={"slot_names": ["slot_old_metrics"]}).json()
    change(demo, "10")  # moves WAL boundary and adds the drill slot
    stale = demo.post(
        f"/api/previews/{preview['id']}/confirm",
        json={"fingerprint": preview["fingerprint"]},
    )
    assert stale.status_code == 409
    assert stale.json()["error"]["code"] == "preview_stale"
