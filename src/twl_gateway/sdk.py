"""Canonical Python SDK facade for the Transactional Webhook Ledger Gateway."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict
from datetime import date, datetime
from pathlib import Path
from types import TracebackType

from twl_gateway.chaos import ChaosHarness
from twl_gateway.inbox import (
    AggregateLeaseLock,
    DeadLetterQueue,
    InboxProcessor,
    PaymentStateMachine,
    WebhookInbox,
)
from twl_gateway.ledger import DoubleEntryLedger, TransactionalOutbox
from twl_gateway.reconciliation import SettlementReconciler
from twl_gateway.security import AntiReplayWindow, RawBytesHmacVerifier
from twl_gateway.shield import ClientPathShield
from twl_gateway.storage import SqliteWalAdapter

DEFAULT_SYNTHETIC_SECRETS: dict[str, tuple[str, ...]] = {
    "stripe": ("whsec_test_synthetic_stripe",),
    "mercado_pago": ("twl_test_synthetic_mp",),
    "mercado_pago_manifest": ("twl_test_synthetic_mp_manifest",),
    "pix_open_finance": ("twl_test_synthetic_pix",),
}


class WebhookLedgerGateway:
    """Canonical facade unifying edge security, inbox, FSM, ledger, outbox, and reconciliation."""

    def __init__(
        self,
        db_path: Path | None = None,
        *,
        secrets_by_provider: Mapping[str, Sequence[str]] | None = None,
        tolerance_seconds: int = 300,
        clock: Callable[[], datetime] | None = None,
        epoch_clock: Callable[[], float] | None = None,
        check_path_shield: bool = True,
    ) -> None:
        resolved_db = db_path if db_path is not None else ClientPathShield.default_db_path()
        self.adapter = SqliteWalAdapter(resolved_db, check_path_shield=check_path_shield)
        self.verifier = RawBytesHmacVerifier(
            secrets_by_provider or DEFAULT_SYNTHETIC_SECRETS,
            anti_replay=AntiReplayWindow(tolerance_seconds=tolerance_seconds, clock=epoch_clock),
        )
        self.inbox = WebhookInbox(self.adapter, clock=clock)
        self.leases = AggregateLeaseLock(self.adapter, clock=clock)
        self.fsm = PaymentStateMachine(self.adapter)
        self.ledger = DoubleEntryLedger(self.adapter, clock=clock)
        self.outbox = TransactionalOutbox(self.adapter, clock=clock)
        self.dlq = DeadLetterQueue(self.adapter, clock=clock)
        self.processor = InboxProcessor(
            self.adapter, self.inbox, self.leases, self.fsm,
            self.ledger, self.outbox, self.dlq, clock=clock,
        )
        self.reconciler = SettlementReconciler(self.adapter)

    def __enter__(self) -> WebhookLedgerGateway:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Close underlying SQLite WAL connections."""
        self.adapter.close()

    def ingest_webhook(
        self,
        *,
        provider: str,
        raw_body: bytes,
        headers: Mapping[str, str],
        provider_event_id: str | None = None,
        aggregate_id: str | None = None,
        event_type: str | None = None,
    ) -> dict[str, object]:
        """Verify raw-bytes HMAC before parsing JSON and persist idempotently in WebhookInbox."""
        verified = self.verifier.verify(provider, raw_body, headers)
        evt_id, agg_id, evt_type = provider_event_id, aggregate_id, event_type
        if not evt_id or not agg_id or not evt_type:
            parsed = json.loads(raw_body.decode("utf-8"))
            if not isinstance(parsed, dict):
                raise ValueError("Webhook payload must be a JSON object")
            evt_id = evt_id or str(parsed.get("event_id") or "")
            agg_id = agg_id or str(parsed.get("payment_id") or parsed.get("aggregate_id") or "")
            evt_type = evt_type or str(parsed.get("event_type") or "")
        if not evt_id or not agg_id or not evt_type:
            raise ValueError("Missing event_id, aggregate_id/payment_id, or event_type")

        res = self.inbox.ingest(
            verified,
            provider_event_id=evt_id,
            aggregate_id=agg_id,
            event_type=evt_type,
            headers=headers,
        )
        return {
            "inbox_id": res.inbox_id,
            "status": res.status,
            "payload_sha256": res.payload_sha256,
            "provider": provider,
            "provider_event_id": evt_id,
        }

    def process_inbox(self, *, worker_id: str = "worker-1", limit: int = 50) -> dict[str, object]:
        """Process pending and due deferred inbox items."""
        results = self.processor.process_due(worker_id=worker_id, limit=limit)
        return {"processed": len(results), "results": [asdict(r) for r in results]}

    def ledger_balance(
        self, *, account_code: str | None = None, currency: str = "BRL"
    ) -> dict[str, object]:
        """Return single account balance or full trial balance in DECIMAL(18,4)."""
        if account_code is not None:
            return {
                "currency": currency,
                "account_code": account_code,
                "balance": self.ledger.account_balance(account_code, currency).format_decimal(),
            }
        return {
            "currency": currency,
            "balances": {
                k: v.format_decimal() for k, v in self.ledger.trial_balance(currency).items()
            },
        }

    def ledger_verify(self) -> dict[str, object]:
        """Audit full ledger SHA-256 hash-chain continuity."""
        return asdict(self.ledger.verify_hash_chain())

    def reconcile(
        self,
        file_path: Path,
        *,
        settlement_date: str,
        timezone_name: str = "America/Manaus",
        currency: str = "BRL",
    ) -> dict[str, object]:
        """Reconcile a CSV or JSON D+1 settlement extract against the ledger."""
        target_date = date.fromisoformat(settlement_date)
        suffix = file_path.suffix.lower()
        if suffix == ".csv":
            report = self.reconciler.reconcile_csv(
                file_path, settlement_date=target_date,
                timezone_name=timezone_name, currency=currency,
            )
        elif suffix == ".json":
            report = self.reconciler.reconcile_json(
                file_path, settlement_date=target_date,
                timezone_name=timezone_name, currency=currency,
            )
        else:
            raise ValueError(f"Unsupported settlement file format: {file_path.suffix}")
        return report.to_dict()

    def dlq_list(self, *, status: str | None = None) -> dict[str, object]:
        """List Dead-Letter Queue entries."""
        entries = self.dlq.list_entries(status=status)
        return {"count": len(entries), "entries": entries}

    def dlq_replay(
        self, provider_event_id: str, *, worker_id: str = "dlq-replay"
    ) -> dict[str, object]:
        """Idempotently replay a Dead-Letter Queue item."""
        return asdict(self.dlq.replay(provider_event_id, self.processor, worker_id=worker_id))

    def chaos_test(
        self,
        work_dir: Path,
        *,
        concurrency: int = 100,
        seed: int = 42,
        eval_output: Path | None = None,
    ) -> dict[str, object]:
        """Execute chaos concurrency suite and optionally write C.O.R.E. eval JSON."""
        report = ChaosHarness(work_dir, concurrency=concurrency, seed=seed).run()
        if eval_output is not None:
            report.write_eval_report(eval_output)
        payload = report.to_core_eval_report()
        payload["double_spend_count"] = report.double_spend_count
        payload["all_passed"] = report.all_passed
        return payload
