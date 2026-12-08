"""Out-of-order inbox processor and audited Dead-Letter Queue (POP_T_190)."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Literal

from twl_gateway.inbox.fsm import PaymentStateMachine
from twl_gateway.inbox.store import AggregateLeaseLock, WebhookInbox
from twl_gateway.ledger.engine import DoubleEntryLedger, LedgerLine
from twl_gateway.ledger.money import DecimalAmount, FloatNotAllowedError, InvalidMoneyError
from twl_gateway.ledger.outbox import TransactionalOutbox
from twl_gateway.storage.adapter import DatabaseAdapter

ProcessOutcome = Literal[
    "PROCESSED",
    "DEFERRED_OUT_OF_ORDER",
    "DEAD_LETTER",
    "LOCK_CONTENDED",
    "ALREADY_PROCESSED",
]

_DLQ_DDL: tuple[str, ...] = (
    """CREATE TABLE IF NOT EXISTS dead_letter_queue (
        dlq_id INTEGER PRIMARY KEY AUTOINCREMENT,
        inbox_id INTEGER NOT NULL UNIQUE,
        provider TEXT NOT NULL,
        provider_event_id TEXT NOT NULL,
        aggregate_id TEXT NOT NULL,
        event_type TEXT NOT NULL,
        reason TEXT NOT NULL,
        attempts INTEGER NOT NULL,
        status TEXT NOT NULL DEFAULT 'OPEN' CHECK(status IN ('OPEN', 'REPLAYED')),
        created_at_utc TEXT NOT NULL,
        replayed_at_utc TEXT
    )""",
)


def _utc_now() -> datetime:
    return datetime.now(tz=UTC)


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat()


@dataclass(frozen=True)
class ProcessResult:
    """Outcome of processing a single webhook inbox item."""

    inbox_id: int
    provider_event_id: str
    aggregate_id: str
    event_type: str
    outcome: ProcessOutcome
    tx_id: str | None = None
    outbox_id: int | None = None


def _to_amount(raw: object, currency: str) -> DecimalAmount:
    if isinstance(raw, (bool, float)):
        raise FloatNotAllowedError(f"Float/bool forbidden in payload amount: {type(raw).__name__}")
    if not isinstance(raw, (str, int, Decimal)):
        raise InvalidMoneyError(f"Missing or invalid monetary value: {raw!r}")
    return DecimalAmount.from_value(raw, currency)


def _build_ledger_lines(
    event_type: str, payload: Mapping[str, object]
) -> tuple[list[LedgerLine], int, int, int]:
    currency = str(payload.get("currency", "BRL"))
    if event_type == "payment.authorized":
        return ([], 0, 0, 0)
    if event_type == "payment.captured":
        gross = _to_amount(payload.get("gross_amount"), currency)
        fee_raw = payload.get("fee_amount", "0.0000")
        fee = _to_amount(fee_raw, currency)
        net_subunits = gross.subunits - fee.subunits
        if net_subunits <= 0:
            raise InvalidMoneyError("Net captured amount must be strictly positive")
        net = DecimalAmount.from_subunits(net_subunits, currency)
        lines = [LedgerLine("ASSET:GATEWAY_RECEIVABLE", "DEBIT", net)]
        if fee.subunits > 0:
            lines.append(LedgerLine("EXPENSE:GATEWAY_FEE", "DEBIT", fee))
        lines.append(LedgerLine("REVENUE:GROSS_SALES", "CREDIT", gross))
        return (lines, gross.subunits, fee.subunits, 0)
    if event_type in ("payment.partial_refunded", "refund.succeeded"):
        refund = _to_amount(payload.get("refund_amount"), currency)
        lines = [
            LedgerLine("CONTRA_REVENUE:REFUNDS", "DEBIT", refund),
            LedgerLine("ASSET:GATEWAY_RECEIVABLE", "CREDIT", refund),
        ]
        return (lines, 0, 0, refund.subunits)
    if event_type == "charge.disputed":
        dispute = _to_amount(payload.get("dispute_amount"), currency)
        lines = [
            LedgerLine("EXPENSE:CHARGEBACK_LOSS", "DEBIT", dispute),
            LedgerLine("ASSET:GATEWAY_RECEIVABLE", "CREDIT", dispute),
        ]
        return (lines, 0, 0, 0)
    if event_type == "payment.settled":
        net = _to_amount(payload.get("net_amount"), currency)
        lines = [
            LedgerLine("ASSET:CASH_CLEARING", "DEBIT", net),
            LedgerLine("ASSET:GATEWAY_RECEIVABLE", "CREDIT", net),
        ]
        return (lines, 0, 0, 0)
    raise ValueError(f"Unsupported event_type for ledger posting: {event_type}")


class DeadLetterQueue:
    """Audited Dead-Letter Queue supporting idempotent operator replay."""

    def __init__(
        self,
        adapter: DatabaseAdapter,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._adapter = adapter
        self._clock: Callable[[], datetime] = clock if clock is not None else _utc_now
        self._adapter.init_schema(_DLQ_DDL)

    def list_entries(self, status: str | None = None) -> list[dict[str, object]]:
        """List DLQ entries optionally filtered by status ('OPEN' or 'REPLAYED')."""
        with self._adapter.read_connection() as conn:
            if status is None:
                rows = conn.execute(
                    "SELECT * FROM dead_letter_queue ORDER BY dlq_id ASC"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM dead_letter_queue WHERE status = ? ORDER BY dlq_id ASC",
                    (status,),
                ).fetchall()
        return [dict(r) for r in rows]

    def replay(
        self,
        provider_event_id: str,
        processor: InboxProcessor,
        *,
        worker_id: str = "dlq-replay",
    ) -> ProcessResult:
        """Idempotently replay a dead-lettered webhook event through InboxProcessor."""
        with self._adapter.read_connection() as conn:
            dlq_row = conn.execute(
                "SELECT * FROM dead_letter_queue WHERE provider_event_id = ? "
                "ORDER BY dlq_id DESC LIMIT 1",
                (provider_event_id,),
            ).fetchone()
            if dlq_row is None:
                raise KeyError(f"DLQ entry not found for event: {provider_event_id}")
            inbox_id = int(dlq_row["inbox_id"])
            inbox_row = conn.execute(
                "SELECT status FROM webhook_inbox WHERE id = ?", (inbox_id,)
            ).fetchone()
            if inbox_row is not None and str(inbox_row["status"]) == "PROCESSED":
                return ProcessResult(
                    inbox_id=inbox_id,
                    provider_event_id=provider_event_id,
                    aggregate_id=str(dlq_row["aggregate_id"]),
                    event_type=str(dlq_row["event_type"]),
                    outcome="ALREADY_PROCESSED",
                )

        now_iso = _iso_utc(self._clock())
        with self._adapter.write_transaction() as conn:
            conn.execute(
                "UPDATE webhook_inbox SET status = 'PENDING', attempt_count = 0, "
                "next_retry_at_utc = NULL, updated_at_utc = ? WHERE id = ?",
                (now_iso, inbox_id),
            )

        result = processor.process_inbox_id(inbox_id, worker_id=worker_id)
        if result.outcome in ("PROCESSED", "ALREADY_PROCESSED"):
            replayed_iso = _iso_utc(self._clock())
            with self._adapter.write_transaction() as conn:
                conn.execute(
                    "UPDATE dead_letter_queue SET status = 'REPLAYED', replayed_at_utc = ? "
                    "WHERE dlq_id = ?",
                    (replayed_iso, int(dlq_row["dlq_id"])),
                )
        return result


class InboxProcessor:
    """Orchestrates lease locking, out-of-order FSM, ledger posting, outbox, and DLQ."""

    def __init__(
        self,
        adapter: DatabaseAdapter,
        inbox: WebhookInbox,
        leases: AggregateLeaseLock,
        fsm: PaymentStateMachine,
        ledger: DoubleEntryLedger,
        outbox: TransactionalOutbox,
        dlq: DeadLetterQueue,
        *,
        defer_backoff_seconds: float = 1.0,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._adapter = adapter
        self._inbox = inbox
        self._leases = leases
        self._fsm = fsm
        self._ledger = ledger
        self._outbox = outbox
        self._dlq = dlq
        self._defer_backoff_seconds = defer_backoff_seconds
        self._clock: Callable[[], datetime] = clock if clock is not None else _utc_now

    def process_inbox_id(self, inbox_id: int, *, worker_id: str = "worker-1") -> ProcessResult:
        """Process one webhook_inbox row inside an exclusive lease and ACID transaction."""
        with self._adapter.read_connection() as conn:
            meta = conn.execute(
                "SELECT provider_event_id, aggregate_id, event_type "
                "FROM webhook_inbox WHERE id = ?",
                (inbox_id,),
            ).fetchone()
        if meta is None:
            raise KeyError(f"Inbox row not found: {inbox_id}")

        provider_event_id = str(meta["provider_event_id"])
        aggregate_id = str(meta["aggregate_id"])
        event_type = str(meta["event_type"])

        if not self._leases.acquire(aggregate_id, worker_id):
            return ProcessResult(inbox_id, provider_event_id, aggregate_id, event_type,
                                 "LOCK_CONTENDED")

        try:
            now_dt = self._clock()
            now_iso = _iso_utc(now_dt)
            with self._adapter.write_transaction() as conn:
                row = conn.execute(
                    "SELECT * FROM webhook_inbox WHERE id = ?", (inbox_id,)
                ).fetchone()
                assert row is not None
                if str(row["status"]) == "PROCESSED":
                    return ProcessResult(
                        inbox_id, provider_event_id, aggregate_id, event_type, "ALREADY_PROCESSED"
                    )

                provider = str(row["provider"])
                payload = json.loads(bytes(row["raw_body"]).decode("utf-8"))
                currency = str(payload.get("currency", "BRL"))
                payment = self._fsm.get_or_create_in_conn(conn, aggregate_id, currency, now_iso)
                decision, target_state = self._fsm.evaluate(payment.state, event_type)

                if decision == "APPLY":
                    lines, gross_d, fee_d, ref_d = _build_ledger_lines(event_type, payload)
                    self._fsm.update_optimistic_in_conn(
                        conn, payment_id=aggregate_id, expected_version=payment.version,
                        new_state=target_state, gross_delta=gross_d, fee_delta=fee_d,
                        refund_delta=ref_d, now_iso=now_iso,
                    )
                    tx_id: str | None = None
                    if lines:
                        raw_occ = payload.get("occurred_at_utc")
                        occ_dt = now_dt
                        if isinstance(raw_occ, str):
                            parsed_occ = datetime.fromisoformat(raw_occ)
                            occ_dt = (
                                parsed_occ.replace(tzinfo=UTC)
                                if parsed_occ.tzinfo is None
                                else parsed_occ.astimezone(UTC)
                            )
                        tx = self._ledger.post_transaction_in_conn(
                            conn, idempotency_key=f"{provider}:{provider_event_id}",
                            event_id=provider_event_id, lines=lines, occurred_at_utc=occ_dt,
                        )
                        tx_id = tx.tx_id
                    outbox_id = self._outbox.enqueue_in_conn(
                        conn,
                        event_id=f"out:{provider}:{provider_event_id}",
                        aggregate_id=aggregate_id,
                        topic=event_type,
                        payload={
                            "provider": provider,
                            "provider_event_id": provider_event_id,
                            "aggregate_id": aggregate_id,
                            "state": target_state,
                            "tx_id": tx_id,
                        },
                    )
                    conn.execute(
                        "UPDATE webhook_inbox SET status = 'PROCESSED', next_retry_at_utc = NULL, "
                        "last_error = NULL, updated_at_utc = ? WHERE id = ?",
                        (now_iso, inbox_id),
                    )
                    return ProcessResult(
                        inbox_id, provider_event_id, aggregate_id, event_type,
                        "PROCESSED", tx_id=tx_id, outbox_id=outbox_id,
                    )

                if decision == "NOOP":
                    outbox_id = self._outbox.enqueue_in_conn(
                        conn,
                        event_id=f"out:{provider}:{provider_event_id}",
                        aggregate_id=aggregate_id,
                        topic=event_type,
                        payload={"provider": provider, "provider_event_id": provider_event_id,
                                 "aggregate_id": aggregate_id, "state": payment.state,
                                 "tx_id": None},
                    )
                    conn.execute(
                        "UPDATE webhook_inbox SET status = 'PROCESSED', next_retry_at_utc = NULL, "
                        "last_error = NULL, updated_at_utc = ? WHERE id = ?",
                        (now_iso, inbox_id),
                    )
                    return ProcessResult(
                        inbox_id, provider_event_id, aggregate_id, event_type,
                        "PROCESSED", outbox_id=outbox_id,
                    )

                new_attempts = int(row["attempt_count"]) + 1
                reason = f"{decision}: {event_type} in state {payment.state}"
                if decision == "DEFER" and new_attempts < self._fsm.max_defer_attempts:
                    next_iso = _iso_utc(now_dt + timedelta(seconds=self._defer_backoff_seconds))
                    conn.execute(
                        "UPDATE webhook_inbox SET status = 'DEFERRED_OUT_OF_ORDER', "
                        "attempt_count = ?, next_retry_at_utc = ?, last_error = ?, "
                        "updated_at_utc = ? WHERE id = ?",
                        (new_attempts, next_iso, reason, now_iso, inbox_id),
                    )
                    return ProcessResult(
                        inbox_id, provider_event_id, aggregate_id, event_type,
                        "DEFERRED_OUT_OF_ORDER",
                    )

                conn.execute(
                    "UPDATE webhook_inbox SET status = 'DEAD_LETTER', attempt_count = ?, "
                    "next_retry_at_utc = NULL, last_error = ?, updated_at_utc = ? WHERE id = ?",
                    (new_attempts, reason, now_iso, inbox_id),
                )
                conn.execute(
                    "INSERT INTO dead_letter_queue (inbox_id, provider, provider_event_id, "
                    "aggregate_id, event_type, reason, attempts, status, created_at_utc) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, 'OPEN', ?) "
                    "ON CONFLICT(inbox_id) DO UPDATE SET reason = excluded.reason, "
                    "attempts = excluded.attempts, status = 'OPEN', replayed_at_utc = NULL",
                    (inbox_id, provider, provider_event_id, aggregate_id, event_type,
                     reason, new_attempts, now_iso),
                )
                return ProcessResult(
                    inbox_id, provider_event_id, aggregate_id, event_type, "DEAD_LETTER"
                )
        finally:
            self._leases.release(aggregate_id, worker_id)

    def process_due(self, *, worker_id: str = "worker-1", limit: int = 50) -> list[ProcessResult]:
        """Process PENDING and due DEFERRED_OUT_OF_ORDER inbox items."""
        now_iso = _iso_utc(self._clock())
        with self._adapter.read_connection() as conn:
            rows = conn.execute(
                "SELECT id FROM webhook_inbox WHERE status = 'PENDING' OR "
                "(status = 'DEFERRED_OUT_OF_ORDER' AND next_retry_at_utc <= ?) "
                "ORDER BY id ASC LIMIT ?",
                (now_iso, limit),
            ).fetchall()
        return [self.process_inbox_id(int(r["id"]), worker_id=worker_id) for r in rows]

    def drain(self, *, worker_id: str = "worker-1", max_rounds: int = 10) -> list[ProcessResult]:
        """Repeatedly run process_due until queue settles or max_rounds is reached."""
        results: list[ProcessResult] = []
        for _ in range(max_rounds):
            batch = self.process_due(worker_id=worker_id)
            if not batch:
                break
            results.extend(batch)
        return results
