"""Logical-slot long-transaction drill.

Scenario: a subscriber has confirmed newer commits, yet WAL is still piling
up.  The on-call DBA must find *which transaction* is holding the logical
slot's restart_lsn back.  The drill owns exactly one active logical slot that
is never bound to a subscription; WAL records (first change / commit / abort
of a transaction, plus subscriber feedback) are entered through dedicated
endpoints and each move the WAL boundary forwards.

Retention model (see :func:`app.analysis.compute_drill_retention`):

    restart_lsn = min(confirmed_flush_lsn,
                      first_change_lsn of every open txn,
                      first_change_lsn of every committed txn whose
                      commit is not yet covered by confirmed_flush_lsn)

Aborted txns stop pinning as soon as they abort.  Retention is computed from
the one-row-per-xid ``drill_xacts`` table with aggregate queries; the record
stream is audit trail only and never replayed.
"""

from __future__ import annotations

import sqlite3
from typing import Any

from . import db
from .analysis import compute_drill_retention
from .errors import Conflict, NotFound
from .lsn import format_lsn, human_bytes, parse_lsn

DRILL_SLOT_NAME = "slot_drill"
DRILL_PLUGIN = "pgoutput"
CHANGE_RECORD_STEP = 1024 * 1024  # new records land 1 MiB past the WAL boundary


# ---------------------------------------------------------------------------
# State helpers
# ---------------------------------------------------------------------------


def get_drill_row(conn: sqlite3.Connection) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM drill_state WHERE id = 1").fetchone()


def is_drill_active(conn: sqlite3.Connection) -> bool:
    row = get_drill_row(conn)
    return row is not None and int(row["active"]) == 1


def require_active(conn: sqlite3.Connection) -> sqlite3.Row:
    row = get_drill_row(conn)
    if row is None or int(row["active"]) != 1:
        raise Conflict("drill_not_active", "逻辑槽事务演练未开始，请先 POST /api/drill/start")
    return row


def require_inactive(conn: sqlite3.Connection) -> None:
    if is_drill_active(conn):
        raise Conflict("drill_already_active", f"演练已在进行（槽 {DRILL_SLOT_NAME}），请先结束或重置")


def is_drill_slot(conn: sqlite3.Connection, name: str) -> bool:
    row = conn.execute("SELECT drill_managed FROM slots WHERE name = ?", (name,)).fetchone()
    return row is not None and int(row["drill_managed"]) == 1


def guard_slot_not_drill_managed(conn: sqlite3.Connection, name: str) -> None:
    """Original inventory endpoints must never rewrite the drill slot."""
    if is_drill_slot(conn, name):
        raise Conflict(
            "drill_slot_protected",
            f"槽 {name} 由逻辑槽事务演练托管，原库存接口拒绝改写；"
            "请使用 /api/drill 下的演练接口，或先结束演练",
        )


def guard_slot_name_available(conn: sqlite3.Connection, name: str) -> None:
    if name == DRILL_SLOT_NAME:
        raise Conflict(
            "drill_slot_reserved",
            f"槽名 {DRILL_SLOT_NAME} 为逻辑槽事务演练保留，原库存接口不能创建；"
            "请通过 POST /api/drill/start 开演",
        )
    if conn.execute("SELECT 1 FROM slots WHERE name = ?", (name,)).fetchone() is not None:
        raise Conflict("slot_exists", f"槽 {name} 已存在")


def guard_cluster_forward(conn: sqlite3.Connection, new_lsn: int) -> None:
    """During a drill the shared WAL boundary can never be rolled backwards."""
    if not is_drill_active(conn):
        return
    current = int(conn.execute("SELECT wal_boundary_lsn FROM cluster WHERE id = 1").fetchone()[0])
    if new_lsn < current:
        raise Conflict(
            "drill_boundary_no_rewind",
            "演练期间 WAL 边界只能由录入记录向前推进，拒绝回拨",
            current=format_lsn(current),
            requested=format_lsn(new_lsn),
        )


# ---------------------------------------------------------------------------
# Retention recompute (aggregate only, no record replay)
# ---------------------------------------------------------------------------


def _retention(conn: sqlite3.Connection) -> dict[str, Any]:
    row = require_active(conn)
    slot = conn.execute("SELECT * FROM slots WHERE name = ?", (row["slot_name"],)).fetchone()
    boundary = int(conn.execute("SELECT wal_boundary_lsn FROM cluster WHERE id = 1").fetchone()[0])
    xacts = [
        dict(r)
        for r in conn.execute(
            "SELECT xid, status, first_change_lsn, commit_lsn FROM drill_xacts"
        ).fetchall()
    ]
    return compute_drill_retention(xacts, int(slot["confirmed_flush_lsn"]), boundary)


def _apply_retention(conn: sqlite3.Connection, now: int) -> dict[str, Any]:
    """Recompute restart_lsn from xact metadata and persist it on the slot."""
    row = require_active(conn)
    retention = _retention(conn)
    conn.execute(
        "UPDATE slots SET restart_lsn = ?, updated_at = ? WHERE name = ? AND drill_managed = 1",
        (retention["restart_lsn"], now, row["slot_name"]),
    )
    return retention


def _next_record_lsn(conn: sqlite3.Connection) -> int:
    boundary = int(conn.execute("SELECT wal_boundary_lsn FROM cluster WHERE id = 1").fetchone()[0])
    return boundary + CHANGE_RECORD_STEP


def _advance_boundary(conn: sqlite3.Connection, lsn: int, now: int) -> None:
    conn.execute(
        "UPDATE cluster SET wal_boundary_lsn = ?, updated_at = ? WHERE id = 1",
        (lsn, now),
    )


def _insert_record(
    conn: sqlite3.Connection,
    *,
    lsn: int,
    record_type: str,
    xid: str | None,
    now: int,
    note: str | None,
) -> None:
    try:
        conn.execute(
            "INSERT INTO drill_records (lsn, record_type, xid, at, note) VALUES (?, ?, ?, ?, ?)",
            (lsn, record_type, xid, now, note),
        )
    except sqlite3.IntegrityError as exc:  # UNIQUE(lsn)
        raise Conflict("lsn_not_advanced", f"LSN {format_lsn(lsn)} 已存在，新记录必须越过当前 WAL 边界") from exc


def _get_xact(conn: sqlite3.Connection, xid: str) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM drill_xacts WHERE xid = ?", (xid,)).fetchone()
    if row is None:
        raise NotFound(f"事务 {xid} 不存在，请先录入首条变更", xid=xid)
    return row


# ---------------------------------------------------------------------------
# Drill lifecycle
# ---------------------------------------------------------------------------


def start_drill(conn: sqlite3.Connection) -> dict[str, Any]:
    now = db.utc_now()
    with db.WRITE_LOCK, db.transaction(conn):
        require_inactive(conn)
        if conn.execute("SELECT 1 FROM slots WHERE name = ?", (DRILL_SLOT_NAME,)).fetchone() is not None:
            raise Conflict("slot_exists", f"槽 {DRILL_SLOT_NAME} 已存在")
        boundary = int(
            conn.execute("SELECT wal_boundary_lsn FROM cluster WHERE id = 1").fetchone()[0]
        )
        # One unsubscribed active logical slot; retention and confirmation
        # positions both start exactly on the current WAL boundary.
        conn.execute(
            """
            INSERT INTO slots
                (name, slot_type, restart_lsn, confirmed_flush_lsn, active, disabled,
                 wal_status, plugin, note, updated_at, drill_managed)
            VALUES (?, 'logical', ?, ?, 1, 0, 'reserved', ?, ?, ?, 1)
            """,
            (
                DRILL_SLOT_NAME,
                boundary,
                boundary,
                DRILL_PLUGIN,
                "演练专用：未绑订阅的活跃逻辑槽，模拟长事务拖住保留位点",
                now,
            ),
        )
        conn.execute(
            "INSERT INTO drill_state (id, slot_name, started_at, active) VALUES (1, ?, ?, 1)",
            (DRILL_SLOT_NAME, now),
        )
        db.bump_revision(conn, now)
        db.record_event(conn, "drill_started", detail={"slot": DRILL_SLOT_NAME, "boundary": boundary}, at=now)
        return drill_state(conn)


def finish_drill(conn: sqlite3.Connection, *, force: bool) -> dict[str, Any]:
    now = db.utc_now()
    with db.WRITE_LOCK, db.transaction(conn):
        row = require_active(conn)
        open_xids = [
            r["xid"] for r in conn.execute("SELECT xid FROM drill_xacts WHERE status = 'open'").fetchall()
        ]
        if open_xids and not force:
            raise Conflict(
                "drill_open_transactions",
                "仍有未结束事务，拒绝结束演练；先提交/回滚它们，或显式 force=true",
                open_xids=open_xids,
            )
        slot_name = row["slot_name"]
        # No subscription can ever be bound (binding endpoints reject the
        # slot), so no detach work is needed here.
        conn.execute("DELETE FROM slots WHERE name = ? AND drill_managed = 1", (slot_name,))
        db.reset_drill_tables(conn)
        db.bump_revision(conn, now)
        db.record_event(
            conn,
            "drill_finished",
            detail={"slot": slot_name, "forced": bool(force), "open_xids": open_xids},
            at=now,
        )
        return {"ok": True, "finished": slot_name, "forced": bool(force), "open_xids": open_xids}


# ---------------------------------------------------------------------------
# Transaction / record entry
# ---------------------------------------------------------------------------


def record_change(conn: sqlite3.Connection, xid: str, note: str | None) -> dict[str, Any]:
    now = db.utc_now()
    with db.WRITE_LOCK, db.transaction(conn):
        require_active(conn)
        existing = conn.execute("SELECT xid, status FROM drill_xacts WHERE xid = ?", (xid,)).fetchone()
        if existing is not None:
            raise Conflict(
                "xact_exists",
                f"事务 {xid} 已存在（状态 {existing['status']}），首条变更只能录入一次",
                xid=xid,
            )
        lsn = _next_record_lsn(conn)
        conn.execute(
            """
            INSERT INTO drill_xacts (xid, status, first_change_lsn, created_at, updated_at)
            VALUES (?, 'open', ?, ?, ?)
            """,
            (xid, lsn, now, now),
        )
        _insert_record(conn, lsn=lsn, record_type="change", xid=xid, now=now, note=note)
        _advance_boundary(conn, lsn, now)
        retention = _apply_retention(conn, now)
        db.bump_revision(conn, now)
        db.record_event(
            conn,
            "drill_change",
            detail={"xid": xid, "lsn": format_lsn(lsn), "restart_lsn": format_lsn(retention["restart_lsn"])},
            at=now,
        )
        return drill_state(conn)


def _finalize_xact(conn: sqlite3.Connection, xid: str, new_status: str, note: str | None, now: int) -> dict[str, Any]:
    row = require_active(conn)
    xact = _get_xact(conn, xid)
    if xact["status"] != "open":
        raise Conflict(
            "xact_not_open",
            f"事务 {xid} 状态为 {xact['status']}，只能对 open 事务提交或回滚",
            xid=xid,
        )
    lsn = _next_record_lsn(conn)
    conn.execute(
        "UPDATE drill_xacts SET status = ?, commit_lsn = ?, updated_at = ? WHERE xid = ?",
        (new_status, lsn if new_status == "committed" else None, now, xid),
    )
    _insert_record(
        conn,
        lsn=lsn,
        record_type="commit" if new_status == "committed" else "abort",
        xid=xid,
        now=now,
        note=note,
    )
    _advance_boundary(conn, lsn, now)
    retention = _apply_retention(conn, now)
    db.bump_revision(conn, now)
    db.record_event(
        conn,
        f"drill_{new_status}",
        detail={
            "xid": xid,
            "lsn": format_lsn(lsn),
            "restart_lsn": format_lsn(retention["restart_lsn"]),
            "slot": row["slot_name"],
        },
        at=now,
    )
    return drill_state(conn)


def commit_xact(conn: sqlite3.Connection, xid: str, note: str | None) -> dict[str, Any]:
    now = db.utc_now()
    with db.WRITE_LOCK, db.transaction(conn):
        return _finalize_xact(conn, xid, "committed", note, now)


def abort_xact(conn: sqlite3.Connection, xid: str, note: str | None) -> dict[str, Any]:
    now = db.utc_now()
    with db.WRITE_LOCK, db.transaction(conn):
        return _finalize_xact(conn, xid, "aborted", note, now)


def feedback(conn: sqlite3.Connection, confirmed_flush_lsn: str, note: str | None) -> dict[str, Any]:
    """Subscriber feedback: confirmed_flush_lsn may only move forwards, and
    only onto an existing commit LSN."""
    now = db.utc_now()
    requested = parse_lsn(confirmed_flush_lsn)
    with db.WRITE_LOCK, db.transaction(conn):
        row = require_active(conn)
        slot = conn.execute("SELECT * FROM slots WHERE name = ?", (row["slot_name"],)).fetchone()
        current_flush = int(slot["confirmed_flush_lsn"])
        if requested < current_flush:
            raise Conflict(
                "feedback_no_rewind",
                "确认位点只能前进，拒绝回拨",
                current=format_lsn(current_flush),
                requested=format_lsn(requested),
            )
        if requested == current_flush:
            raise Conflict(
                "feedback_not_advanced",
                "确认位点没有前进；只能确认到更晚的已提交位点",
                current=format_lsn(current_flush),
            )
        commit = conn.execute(
            "SELECT xid FROM drill_xacts WHERE status = 'committed' AND commit_lsn = ?",
            (requested,),
        ).fetchone()
        if commit is None:
            raise Conflict(
                "feedback_unknown_commit",
                "确认位点只能前进到一笔已存在的提交位点",
                requested=format_lsn(requested),
            )
        conn.execute(
            "UPDATE slots SET confirmed_flush_lsn = ?, updated_at = ? WHERE name = ? AND drill_managed = 1",
            (requested, now, row["slot_name"]),
        )
        # Feedback reuses an existing commit LSN, so it is recorded through the
        # event stream rather than drill_records (whose UNIQUE(lsn) guards the
        # WAL record sequence).
        retention = _apply_retention(conn, now)
        db.bump_revision(conn, now)
        db.record_event(
            conn,
            "drill_feedback",
            detail={
                "confirmed_flush_lsn": format_lsn(requested),
                "restart_lsn": format_lsn(retention["restart_lsn"]),
                "xid": commit["xid"],
                "note": note,
            },
            at=now,
        )
        return drill_state(conn)


# ---------------------------------------------------------------------------
# Reads
# ---------------------------------------------------------------------------


def _xact_view(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "xid": row["xid"],
        "status": row["status"],
        "first_change_lsn": format_lsn(int(row["first_change_lsn"])),
        "commit_lsn": format_lsn(int(row["commit_lsn"])) if row["commit_lsn"] is not None else None,
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def drill_state(conn: sqlite3.Connection) -> dict[str, Any]:
    """Full drill document.  Retention numbers come from aggregate queries on
    drill_xacts; drill_records is only included as a bounded audit trail."""
    row = get_drill_row(conn)
    if row is None or int(row["active"]) != 1:
        return {"active": False}
    slot = conn.execute("SELECT * FROM slots WHERE name = ?", (row["slot_name"],)).fetchone()
    boundary = int(conn.execute("SELECT wal_boundary_lsn FROM cluster WHERE id = 1").fetchone()[0])
    xact_rows = conn.execute(
        "SELECT * FROM drill_xacts ORDER BY first_change_lsn, xid"
    ).fetchall()
    retention = compute_drill_retention(
        [dict(r) for r in xact_rows], int(slot["confirmed_flush_lsn"]), boundary
    )
    record_rows = conn.execute(
        "SELECT lsn, record_type, xid, at, note FROM drill_records ORDER BY id DESC LIMIT 100"
    ).fetchall()
    return {
        "active": True,
        "slot_name": row["slot_name"],
        "started_at": row["started_at"],
        "wal_boundary_lsn": format_lsn(boundary),
        "slot": {
            "restart_lsn": format_lsn(int(slot["restart_lsn"])),
            "confirmed_flush_lsn": format_lsn(int(slot["confirmed_flush_lsn"])),
            "active": bool(slot["active"]),
            "plugin": slot["plugin"],
            "wal_status": slot["wal_status"],
            "subscriptions": [],
        },
        "transactions": [_xact_view(r) for r in xact_rows],
        "retention": {
            "restart_lsn": format_lsn(retention["restart_lsn"]),
            "confirmed_flush_lsn": format_lsn(retention["confirmed_flush_lsn"]),
            "retained_bytes": retention["retained_bytes"],
            "retained_human": human_bytes(retention["retained_bytes"]),
            "blocking_xacts": [
                {
                    "xid": c["xid"],
                    "status": c["status"],
                    "first_change_lsn": format_lsn(c["first_change_lsn"]),
                    "commit_lsn": format_lsn(c["commit_lsn"]) if c["commit_lsn"] is not None else None,
                }
                for c in retention["blocking_xacts"]
            ],
            "candidates": [
                {
                    "xid": c["xid"],
                    "status": c["status"],
                    "pin_lsn": format_lsn(c["pin_lsn"]),
                    "pins_restart": c["pin_lsn"] == retention["restart_lsn"],
                }
                for c in retention["retention_candidates"]
            ],
            "open_count": retention["open_count"],
            "unconfirmed_committed_count": retention["unconfirmed_committed_count"],
        },
        "recent_records": [
            {
                "lsn": format_lsn(int(r["lsn"])),
                "record_type": r["record_type"],
                "xid": r["xid"],
                "at": r["at"],
                "note": r["note"],
            }
            for r in record_rows
        ],
    }


def reconcile_on_startup(conn: sqlite3.Connection) -> None:
    """Recompute the drill slot's restart_lsn after a process restart.

    All state is durable, so this only converges the cached position on the
    slot row with the transaction metadata; the drill can continue afterwards.
    """
    if not is_drill_active(conn):
        return
    now = db.utc_now()
    with db.WRITE_LOCK, db.transaction(conn):
        _apply_retention(conn, now)
