"""Unit tests for out-of-order FSM convergence, TransactionalOutbox, and DLQ."""

from __future__ import annotations

import itertools
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from twl_gateway.inbox import (
    AggregateLeaseLock,
    DeadLetterQueue,
    InboxProcessor,
    OptimisticLockConflictError,
    PaymentStateMachine,
    WebhookInbox,
)
from twl_gateway.ledger import (
    DoubleEntryLedger,
    FloatNotAllowedError,
    OutboxMessage,
    TransactionalOutbox,
)
from twl_gateway.security import AntiReplayWindow, RawBytesHmacVerifier, sign_raw_payload
from twl_gateway.storage import SqliteWalAdapter

NOW_EPOCH = 1_796_700_000
SECRET = "whsec_test_phase02_01"


def _setup_stack(
    db_path: Path, clock_ref: list[datetime]
) -> tuple[
    SqliteWalAdapter,
    RawBytesHmacVerifier,
    WebhookInbox,
    PaymentStateMachine,
    DoubleEntryLedger,
    TransactionalOutbox,
    DeadLetterQueue,
    InboxProcessor,
]:
    adapter = SqliteWalAdapter(db_path)
    verifier = RawBytesHmacVerifier(
        secrets_by_provider={"stripe": [SECRET]},
        anti_replay=AntiReplayWindow(tolerance_seconds=300, clock=lambda: float(NOW_EPOCH)),
    )
    inbox = WebhookInbox(adapter, clock=lambda: clock_ref[0])
    leases = AggregateLeaseLock(adapter, clock=lambda: clock_ref[0])
    fsm = PaymentStateMachine(adapter)
    ledger = DoubleEntryLedger(adapter, clock=lambda: clock_ref[0])
    outbox = TransactionalOutbox(adapter, clock=lambda: clock_ref[0])
    dlq = DeadLetterQueue(adapter, clock=lambda: clock_ref[0])
    processor = InboxProcessor(
        adapter, inbox, leases, fsm, ledger, outbox, dlq,
        defer_backoff_seconds=1.0, clock=lambda: clock_ref[0],
    )
    return adapter, verifier, inbox, fsm, ledger, outbox, dlq, processor


def _ingest_event(
    verifier: RawBytesHmacVerifier,
    inbox: WebhookInbox,
    *,
    event_id: str,
    payment_id: str,
    event_type: str,
    payload: dict[str, object],
) -> int:
    raw = json.dumps(payload, separators=(",", ":")).encode()
    hdrs = sign_raw_payload("stripe", SECRET, raw, NOW_EPOCH)
    verified = verifier.verify("stripe", raw, hdrs)
    res = inbox.ingest(
        verified, provider_event_id=event_id, aggregate_id=payment_id,
        event_type=event_type, headers=hdrs,
    )
    return res.inbox_id


@pytest.mark.parametrize(
    "perm_idx,order",
    list(enumerate(itertools.permutations([
        "payment.authorized",
        "payment.captured",
        "payment.partial_refunded",
        "charge.disputed",
    ]))),
)
def test_all_24_out_of_order_permutations_converge(
    tmp_path: Path, perm_idx: int, order: tuple[str, ...]
) -> None:
    clock_ref = [datetime(2026, 12, 8, 21, 0, 0, tzinfo=UTC)]
    adapter, verifier, inbox, fsm, ledger, outbox, dlq, processor = _setup_stack(
        tmp_path / f"perm_{perm_idx}.db", clock_ref
    )
    try:
        payloads: dict[str, dict[str, object]] = {
            "payment.authorized": {"currency": "BRL"},
            "payment.captured": {
                "currency": "BRL", "gross_amount": "100.0000", "fee_amount": "3.5000"
            },
            "payment.partial_refunded": {"currency": "BRL", "refund_amount": "20.0000"},
            "charge.disputed": {"currency": "BRL", "dispute_amount": "15.0000"},
        }
        for idx, evt_type in enumerate(order):
            _ingest_event(
                verifier, inbox, event_id=f"evt_{perm_idx}_{idx}",
                payment_id="pay_conv_01", event_type=evt_type, payload=payloads[evt_type],
            )

        for _ in range(5):
            processor.process_due()
            clock_ref[0] = clock_ref[0] + timedelta(seconds=2)

        payment = fsm.get_payment("pay_conv_01")
        assert payment is not None
        assert payment.state == "DISPUTED"
        assert ledger.account_balance("ASSET:GATEWAY_RECEIVABLE").format_decimal() == "61.5000"
        assert ledger.account_balance("EXPENSE:GATEWAY_FEE").format_decimal() == "3.5000"
        assert ledger.account_balance("REVENUE:GROSS_SALES").format_decimal() == "100.0000"
        assert ledger.account_balance("CONTRA_REVENUE:REFUNDS").format_decimal() == "20.0000"
        assert ledger.account_balance("EXPENSE:CHARGEBACK_LOSS").format_decimal() == "15.0000"
        assert ledger.verify_hash_chain().valid is True
        assert len(dlq.list_entries("OPEN")) == 0
        assert len(outbox.list_messages()) == 4
    finally:
        adapter.close()


def test_atomic_outbox_rollback_and_backoff_dispatcher(tmp_path: Path) -> None:
    clock_ref = [datetime(2026, 12, 8, 21, 0, 0, tzinfo=UTC)]
    adapter, verifier, inbox, fsm, ledger, outbox, dlq, processor = _setup_stack(
        tmp_path / "outbox.db", clock_ref
    )
    try:
        # Float in payload causes ledger construction failure -> atomic rollback (0 outbox rows)
        bad_id = _ingest_event(
            verifier, inbox, event_id="evt_bad_float", payment_id="pay_bad",
            event_type="payment.captured", payload={"currency": "BRL", "gross_amount": 100.0},
        )
        with pytest.raises(FloatNotAllowedError):
            processor.process_inbox_id(bad_id)
        assert fsm.get_payment("pay_bad") is None
        assert len(outbox.list_messages()) == 0

        ok_id = _ingest_event(
            verifier, inbox, event_id="evt_ok_out", payment_id="pay_ok",
            event_type="payment.captured",
            payload={"currency": "BRL", "gross_amount": "50.0000", "fee_amount": "2.0000"},
        )
        assert processor.process_inbox_id(ok_id).outcome == "PROCESSED"
        assert len(outbox.list_messages("PENDING")) == 1

        calls = 0

        def flaky_handler(msg: OutboxMessage) -> None:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("transient sink timeout")

        s1 = outbox.dispatch_due(flaky_handler, max_attempts=3)
        assert (s1.dispatched, s1.retried, s1.failed) == (0, 1, 0)
        clock_ref[0] = clock_ref[0] + timedelta(seconds=5)
        s2 = outbox.dispatch_due(flaky_handler, max_attempts=3)
        assert (s2.dispatched, s2.retried, s2.failed) == (1, 0, 0)
        assert outbox.list_messages("DISPATCHED")[0].event_id == "out:stripe:evt_ok_out"

        # Permanent failure marks FAILED after max_attempts
        fail_id = _ingest_event(
            verifier, inbox, event_id="evt_fail_out", payment_id="pay_fail",
            event_type="payment.captured",
            payload={"currency": "BRL", "gross_amount": "30.0000"},
        )
        assert processor.process_inbox_id(fail_id).outcome == "PROCESSED"

        def always_fail(msg: OutboxMessage) -> None:
            raise RuntimeError("sink down")

        for _ in range(2):
            outbox.dispatch_due(always_fail, max_attempts=2)
            clock_ref[0] = clock_ref[0] + timedelta(seconds=10)
        assert len(outbox.list_messages("FAILED")) == 1
    finally:
        adapter.close()


def test_dlq_exhaustion_and_idempotent_replay_and_optimistic_lock(tmp_path: Path) -> None:
    clock_ref = [datetime(2026, 12, 8, 21, 0, 0, tzinfo=UTC)]
    adapter, verifier, inbox, fsm, ledger, outbox, dlq, processor = _setup_stack(
        tmp_path / "dlq.db", clock_ref
    )
    try:
        _ingest_event(
            verifier, inbox, event_id="evt_refund_dlq", payment_id="pay_dlq",
            event_type="refund.succeeded",
            payload={"currency": "BRL", "refund_amount": "40.0000"},
        )
        for _ in range(fsm.max_defer_attempts):
            processor.process_due()
            clock_ref[0] = clock_ref[0] + timedelta(seconds=2)

        open_dlq = dlq.list_entries("OPEN")
        assert len(open_dlq) == 1
        assert open_dlq[0]["provider_event_id"] == "evt_refund_dlq"

        _ingest_event(
            verifier, inbox, event_id="evt_cap_dlq", payment_id="pay_dlq",
            event_type="payment.captured",
            payload={"currency": "BRL", "gross_amount": "100.0000", "fee_amount": "0.0000"},
        )
        processor.drain()

        res1 = dlq.replay("evt_refund_dlq", processor)
        assert res1.outcome == "PROCESSED"
        res2 = dlq.replay("evt_refund_dlq", processor)
        assert res2.outcome == "ALREADY_PROCESSED"
        assert ledger.account_balance("ASSET:GATEWAY_RECEIVABLE").format_decimal() == "60.0000"
        assert ledger.account_balance("CONTRA_REVENUE:REFUNDS").format_decimal() == "40.0000"
        assert len(dlq.list_entries("REPLAYED")) == 1

        # Optimistic version lock rejects stale version
        with adapter.write_transaction() as conn:
            with pytest.raises(OptimisticLockConflictError):
                fsm.update_optimistic_in_conn(
                    conn, payment_id="pay_dlq", expected_version=0,
                    new_state="SETTLED", gross_delta=0, fee_delta=0, refund_delta=0,
                    now_iso=clock_ref[0].isoformat(),
                )
    finally:
        adapter.close()
