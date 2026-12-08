"""Durable idempotent WebhookInbox and exclusive AggregateLeaseLock (POP_T_190)."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

from twl_gateway.inbox.errors import PayloadTamperingConflictError
from twl_gateway.security.hmac_verifier import VerifiedWebhook
from twl_gateway.storage.adapter import DatabaseAdapter

_INBOX_DDL: tuple[str, ...] = (
    """CREATE TABLE IF NOT EXISTS webhook_inbox (
        id INTEGER PRIMARY KEY AUTOINCREMENT, provider TEXT NOT NULL,
        provider_event_id TEXT NOT NULL, aggregate_id TEXT NOT NULL,
        event_type TEXT NOT NULL, payload_sha256 TEXT NOT NULL,
        raw_body BLOB NOT NULL, headers_json TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'PENDING', attempt_count INTEGER NOT NULL DEFAULT 0,
        next_retry_at_utc TEXT, last_error TEXT,
        received_at_utc TEXT NOT NULL, updated_at_utc TEXT NOT NULL,
        UNIQUE(provider, provider_event_id))""",
    "CREATE INDEX IF NOT EXISTS idx_webhook_inbox_status "
    "ON webhook_inbox (status, received_at_utc)",
    "CREATE INDEX IF NOT EXISTS idx_webhook_inbox_retry "
    "ON webhook_inbox (status, next_retry_at_utc)",
    """CREATE TABLE IF NOT EXISTS inbox_audit_log (
        id INTEGER PRIMARY KEY AUTOINCREMENT, provider TEXT NOT NULL,
        provider_event_id TEXT NOT NULL, event_kind TEXT NOT NULL,
        expected_sha256 TEXT, actual_sha256 TEXT, created_at_utc TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS aggregate_leases (
        aggregate_id TEXT PRIMARY KEY, worker_id TEXT NOT NULL,
        lease_expires_at_utc TEXT NOT NULL, acquired_at_utc TEXT NOT NULL)""",
)


def _utc_now() -> datetime:
    return datetime.now(tz=UTC)


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat()


@dataclass(frozen=True)
class IngestResult:
    """Result of idempotent webhook ingestion."""

    inbox_id: int
    status: Literal["ACCEPTED", "DUPLICATE_IDEMPOTENT"]
    payload_sha256: str


class WebhookInbox:
    """Durable Event Inbox deduplicating on (provider, provider_event_id) + payload SHA-256."""

    def __init__(
        self, adapter: DatabaseAdapter, clock: Callable[[], datetime] | None = None
    ) -> None:
        self._adapter = adapter
        self._clock: Callable[[], datetime] = clock if clock is not None else _utc_now
        self._adapter.init_schema(_INBOX_DDL)

    def ingest(
        self,
        verified: VerifiedWebhook,
        *,
        provider_event_id: str,
        aggregate_id: str,
        event_type: str,
        headers: Mapping[str, str],
    ) -> IngestResult:
        """Persist verified webhook atomically, rejecting hash conflicts for the same event ID."""
        if not provider_event_id or not aggregate_id or not event_type:
            raise ValueError("provider_event_id, aggregate_id, and event_type must be non-empty")

        now_iso = _iso_utc(self._clock())
        headers_json = json.dumps(dict(headers), sort_keys=True, separators=(",", ":"))
        conflict_error: PayloadTamperingConflictError | None = None

        with self._adapter.write_transaction() as conn:
            row = conn.execute(
                "SELECT id, payload_sha256 FROM webhook_inbox "
                "WHERE provider = ? AND provider_event_id = ?",
                (verified.provider, provider_event_id),
            ).fetchone()

            if row is not None:
                expected_sha256 = str(row["payload_sha256"])
                if expected_sha256 == verified.payload_sha256:
                    return IngestResult(
                        inbox_id=int(row["id"]),
                        status="DUPLICATE_IDEMPOTENT",
                        payload_sha256=verified.payload_sha256,
                    )
                conn.execute(
                    "INSERT INTO inbox_audit_log (provider, provider_event_id, event_kind, "
                    "expected_sha256, actual_sha256, created_at_utc) VALUES (?, ?, ?, ?, ?, ?)",
                    (verified.provider, provider_event_id, "PAYLOAD_TAMPERING_CONFLICT",
                     expected_sha256, verified.payload_sha256, now_iso),
                )
                conflict_error = PayloadTamperingConflictError(
                    f"Payload SHA-256 conflict for ({verified.provider}, {provider_event_id})"
                )
            else:
                cur = conn.execute(
                    "INSERT INTO webhook_inbox (provider, provider_event_id, aggregate_id, "
                    "event_type, payload_sha256, raw_body, headers_json, status, attempt_count, "
                    "received_at_utc, updated_at_utc) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, ?, ?)",
                    (verified.provider, provider_event_id, aggregate_id, event_type,
                     verified.payload_sha256, verified.raw_body, headers_json, now_iso, now_iso),
                )
                assert cur.lastrowid is not None
                return IngestResult(
                    inbox_id=int(cur.lastrowid),
                    status="ACCEPTED",
                    payload_sha256=verified.payload_sha256,
                )

        assert conflict_error is not None
        raise conflict_error

    def get_event(self, provider: str, provider_event_id: str) -> dict[str, object] | None:
        """Fetch an inbox record by (provider, provider_event_id)."""
        with self._adapter.read_connection() as conn:
            row = conn.execute(
                "SELECT id, provider, provider_event_id, aggregate_id, event_type, "
                "payload_sha256, raw_body, headers_json, status, attempt_count, "
                "received_at_utc, updated_at_utc FROM webhook_inbox "
                "WHERE provider = ? AND provider_event_id = ?",
                (provider, provider_event_id),
            ).fetchone()
            return dict(row) if row is not None else None

    def list_audit_events(self) -> list[dict[str, object]]:
        """Return recorded inbox security/tampering audit events."""
        with self._adapter.read_connection() as conn:
            rows = conn.execute(
                "SELECT id, provider, provider_event_id, event_kind, expected_sha256, "
                "actual_sha256, created_at_utc FROM inbox_audit_log ORDER BY id ASC"
            ).fetchall()
            return [dict(r) for r in rows]


class AggregateLeaseLock:
    """Exclusive per-aggregate lease lock serializing concurrent workers per payment_id."""

    def __init__(
        self, adapter: DatabaseAdapter, clock: Callable[[], datetime] | None = None
    ) -> None:
        self._adapter = adapter
        self._clock: Callable[[], datetime] = clock if clock is not None else _utc_now
        self._adapter.init_schema(_INBOX_DDL)

    def acquire(self, aggregate_id: str, worker_id: str, ttl_seconds: int = 30) -> bool:
        """Atomically acquire or renew an exclusive lease if free, expired, or same worker."""
        if not aggregate_id or not worker_id:
            raise ValueError("aggregate_id and worker_id must be non-empty")
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")

        now = self._clock()
        now_iso = _iso_utc(now)
        expires_iso = _iso_utc(now + timedelta(seconds=ttl_seconds))

        with self._adapter.write_transaction() as conn:
            row = conn.execute(
                "SELECT worker_id, lease_expires_at_utc FROM aggregate_leases "
                "WHERE aggregate_id = ?",
                (aggregate_id,),
            ).fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO aggregate_leases "
                    "(aggregate_id, worker_id, lease_expires_at_utc, acquired_at_utc) "
                    "VALUES (?, ?, ?, ?)",
                    (aggregate_id, worker_id, expires_iso, now_iso),
                )
                return True
            if str(row["worker_id"]) == worker_id or str(row["lease_expires_at_utc"]) <= now_iso:
                conn.execute(
                    "UPDATE aggregate_leases SET worker_id = ?, lease_expires_at_utc = ?, "
                    "acquired_at_utc = ? WHERE aggregate_id = ?",
                    (worker_id, expires_iso, now_iso, aggregate_id),
                )
                return True
            return False

    def release(self, aggregate_id: str, worker_id: str) -> bool:
        """Release lease only if currently held by worker_id."""
        with self._adapter.write_transaction() as conn:
            cur = conn.execute(
                "DELETE FROM aggregate_leases WHERE aggregate_id = ? AND worker_id = ?",
                (aggregate_id, worker_id),
            )
            return cur.rowcount > 0
