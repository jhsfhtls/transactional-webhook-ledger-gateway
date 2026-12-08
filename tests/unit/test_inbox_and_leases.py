"""Unit tests for durable WebhookInbox idempotency and AggregateLeaseLock."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from twl_gateway.inbox import (
    AggregateLeaseLock,
    PayloadTamperingConflictError,
    WebhookInbox,
)
from twl_gateway.security import AntiReplayWindow, RawBytesHmacVerifier, sign_raw_payload
from twl_gateway.storage import SqliteWalAdapter

NOW_EPOCH = 1_796_700_000


def _verifier() -> RawBytesHmacVerifier:
    return RawBytesHmacVerifier(
        secrets_by_provider={"stripe": ["whsec_test_inbox_01"]},
        anti_replay=AntiReplayWindow(tolerance_seconds=300, clock=lambda: float(NOW_EPOCH)),
    )


def test_inbox_accepts_new_and_deduplicates_identical_event(tmp_path: Path) -> None:
    adapter = SqliteWalAdapter(tmp_path / "inbox.db")
    try:
        inbox = WebhookInbox(adapter)
        verifier = _verifier()
        raw_body = b'{"id":"evt_100","payment_id":"pay_100","amount":"150.0000"}'
        headers = sign_raw_payload("stripe", "whsec_test_inbox_01", raw_body, NOW_EPOCH)
        verified = verifier.verify("stripe", raw_body, headers)

        first = inbox.ingest(
            verified, provider_event_id="evt_100", aggregate_id="pay_100",
            event_type="payment.captured", headers=headers,
        )
        second = inbox.ingest(
            verified, provider_event_id="evt_100", aggregate_id="pay_100",
            event_type="payment.captured", headers=headers,
        )

        assert first.status == "ACCEPTED"
        assert second.status == "DUPLICATE_IDEMPOTENT"
        assert second.inbox_id == first.inbox_id
        stored = inbox.get_event("stripe", "evt_100")
        assert stored is not None
        assert stored["aggregate_id"] == "pay_100"
    finally:
        adapter.close()


def test_inbox_detects_payload_tampering_conflict_and_audits(tmp_path: Path) -> None:
    adapter = SqliteWalAdapter(tmp_path / "tamper.db")
    try:
        inbox = WebhookInbox(adapter)
        verifier = _verifier()

        body_a = b'{"id":"evt_200","amount":"100.0000"}'
        hdr_a = sign_raw_payload("stripe", "whsec_test_inbox_01", body_a, NOW_EPOCH)
        ver_a = verifier.verify("stripe", body_a, hdr_a)
        inbox.ingest(
            ver_a, provider_event_id="evt_200", aggregate_id="pay_200",
            event_type="payment.captured", headers=hdr_a,
        )

        body_b = b'{"id":"evt_200","amount":"999.0000"}'
        hdr_b = sign_raw_payload("stripe", "whsec_test_inbox_01", body_b, NOW_EPOCH)
        ver_b = verifier.verify("stripe", body_b, hdr_b)

        with pytest.raises(PayloadTamperingConflictError) as exc_info:
            inbox.ingest(
                ver_b, provider_event_id="evt_200", aggregate_id="pay_200",
                event_type="payment.captured", headers=hdr_b,
            )
        assert exc_info.value.http_status == 409

        audits = inbox.list_audit_events()
        assert len(audits) == 1
        assert audits[0]["event_kind"] == "PAYLOAD_TAMPERING_CONFLICT"
        assert audits[0]["expected_sha256"] == ver_a.payload_sha256
        assert audits[0]["actual_sha256"] == ver_b.payload_sha256
    finally:
        adapter.close()


def test_aggregate_lease_lock_exclusivity_expiry_and_release(tmp_path: Path) -> None:
    current = [datetime(2026, 12, 8, 20, 0, 0, tzinfo=UTC)]
    adapter = SqliteWalAdapter(tmp_path / "leases.db")
    try:
        leases = AggregateLeaseLock(adapter, clock=lambda: current[0])

        assert leases.acquire("pay_01", "worker_a", ttl_seconds=30) is True
        assert leases.acquire("pay_01", "worker_b", ttl_seconds=30) is False
        assert leases.acquire("pay_01", "worker_a", ttl_seconds=30) is True
        assert leases.release("pay_01", "worker_b") is False

        current[0] = current[0] + timedelta(seconds=31)
        assert leases.acquire("pay_01", "worker_b", ttl_seconds=30) is True
        assert leases.release("pay_01", "worker_b") is True
        assert leases.acquire("pay_01", "worker_a", ttl_seconds=30) is True
    finally:
        adapter.close()
