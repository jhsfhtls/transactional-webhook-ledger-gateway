"""Transactional Outbox with deterministic exponential backoff + jitter (POP_T_190)."""

from __future__ import annotations

import json
import random
import sqlite3
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from twl_gateway.storage.adapter import DatabaseAdapter

_OUTBOX_DDL: tuple[str, ...] = (
    """CREATE TABLE IF NOT EXISTS transactional_outbox (
        outbox_id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id TEXT NOT NULL UNIQUE,
        aggregate_id TEXT NOT NULL,
        topic TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'PENDING' CHECK(status IN ('PENDING', 'DISPATCHED', 'FAILED')),
        attempts INTEGER NOT NULL DEFAULT 0,
        next_attempt_at_utc TEXT NOT NULL,
        last_error TEXT,
        created_at_utc TEXT NOT NULL,
        dispatched_at_utc TEXT
    )""",
    "CREATE INDEX IF NOT EXISTS idx_outbox_due "
    "ON transactional_outbox (status, next_attempt_at_utc)",
)


def _utc_now() -> datetime:
    return datetime.now(tz=UTC)


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat()


@dataclass(frozen=True)
class OutboxMessage:
    """Durable outbox record written atomically alongside a ledger transaction."""

    outbox_id: int
    event_id: str
    aggregate_id: str
    topic: str
    payload_json: str
    status: str
    attempts: int
    next_attempt_at_utc: str
    last_error: str | None
    created_at_utc: str
    dispatched_at_utc: str | None


@dataclass(frozen=True)
class DispatchSummary:
    """Counts from one outbox dispatch batch."""

    dispatched: int
    retried: int
    failed: int


def _row_to_msg(row: sqlite3.Row) -> OutboxMessage:
    return OutboxMessage(
        outbox_id=int(row["outbox_id"]),
        event_id=str(row["event_id"]),
        aggregate_id=str(row["aggregate_id"]),
        topic=str(row["topic"]),
        payload_json=str(row["payload_json"]),
        status=str(row["status"]),
        attempts=int(row["attempts"]),
        next_attempt_at_utc=str(row["next_attempt_at_utc"]),
        last_error=str(row["last_error"]) if row["last_error"] is not None else None,
        created_at_utc=str(row["created_at_utc"]),
        dispatched_at_utc=(
            str(row["dispatched_at_utc"]) if row["dispatched_at_utc"] is not None else None
        ),
    )


class TransactionalOutbox:
    """Atomic transactional outbox avoiding dual-write drift."""

    def __init__(
        self,
        adapter: DatabaseAdapter,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._adapter = adapter
        self._clock: Callable[[], datetime] = clock if clock is not None else _utc_now
        self._adapter.init_schema(_OUTBOX_DDL)

    def enqueue_in_conn(
        self,
        conn: sqlite3.Connection,
        *,
        event_id: str,
        aggregate_id: str,
        topic: str,
        payload: Mapping[str, object],
    ) -> int:
        """Idempotently enqueue an outbox message inside the caller's open SQL transaction."""
        existing = conn.execute(
            "SELECT outbox_id FROM transactional_outbox WHERE event_id = ?", (event_id,)
        ).fetchone()
        if existing is not None:
            return int(existing["outbox_id"])

        now_iso = _iso_utc(self._clock())
        payload_json = json.dumps(dict(payload), sort_keys=True, separators=(",", ":"))
        cur = conn.execute(
            "INSERT INTO transactional_outbox (event_id, aggregate_id, topic, payload_json, "
            "status, attempts, next_attempt_at_utc, created_at_utc) "
            "VALUES (?, ?, ?, ?, 'PENDING', 0, ?, ?)",
            (event_id, aggregate_id, topic, payload_json, now_iso, now_iso),
        )
        assert cur.lastrowid is not None
        return int(cur.lastrowid)

    def dispatch_due(
        self,
        handler: Callable[[OutboxMessage], None],
        *,
        max_attempts: int = 5,
        base_backoff_seconds: float = 1.0,
        max_backoff_seconds: float = 60.0,
        jitter_seed: int = 42,
        limit: int = 50,
    ) -> DispatchSummary:
        """Dispatch due PENDING outbox messages with exponential backoff and jitter."""
        now_dt = self._clock()
        now_iso = _iso_utc(now_dt)
        with self._adapter.read_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM transactional_outbox WHERE status = 'PENDING' "
                "AND next_attempt_at_utc <= ? ORDER BY outbox_id ASC LIMIT ?",
                (now_iso, limit),
            ).fetchall()
        messages = [_row_to_msg(r) for r in rows]

        dispatched, retried, failed = 0, 0, 0
        for msg in messages:
            try:
                handler(msg)
            except Exception as exc:
                new_attempts = msg.attempts + 1
                err_text = str(exc)[:500]
                with self._adapter.write_transaction() as conn:
                    if new_attempts >= max_attempts:
                        conn.execute(
                            "UPDATE transactional_outbox SET status = 'FAILED', "
                            "attempts = ?, last_error = ? WHERE outbox_id = ?",
                            (new_attempts, err_text, msg.outbox_id),
                        )
                        failed += 1
                    else:
                        rng = random.Random(jitter_seed + msg.outbox_id + new_attempts)
                        delay = min(
                            max_backoff_seconds,
                            base_backoff_seconds * (2 ** (new_attempts - 1)),
                        ) + rng.uniform(0.0, 0.5)
                        next_iso = _iso_utc(self._clock() + timedelta(seconds=delay))
                        conn.execute(
                            "UPDATE transactional_outbox SET attempts = ?, "
                            "next_attempt_at_utc = ?, last_error = ? WHERE outbox_id = ?",
                            (new_attempts, next_iso, err_text, msg.outbox_id),
                        )
                        retried += 1
            else:
                sent_iso = _iso_utc(self._clock())
                with self._adapter.write_transaction() as conn:
                    conn.execute(
                        "UPDATE transactional_outbox SET status = 'DISPATCHED', "
                        "dispatched_at_utc = ?, last_error = NULL WHERE outbox_id = ?",
                        (sent_iso, msg.outbox_id),
                    )
                dispatched += 1
        return DispatchSummary(dispatched=dispatched, retried=retried, failed=failed)

    def list_messages(self, status: str | None = None) -> list[OutboxMessage]:
        """List outbox messages optionally filtered by status."""
        with self._adapter.read_connection() as conn:
            if status is None:
                rows = conn.execute(
                    "SELECT * FROM transactional_outbox ORDER BY outbox_id ASC"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM transactional_outbox WHERE status = ? ORDER BY outbox_id ASC",
                    (status,),
                ).fetchall()
        return [_row_to_msg(r) for r in rows]
