"""Adversarial security tests for raw-bytes HMAC, anti-replay, payload limits, and live keys."""

from __future__ import annotations

import pytest

from twl_gateway.security import (
    MAX_PAYLOAD_BYTES,
    AntiReplayWindow,
    ExpiredTimestampError,
    InvalidSignatureError,
    LiveSecretDetectedError,
    PayloadTooLargeError,
    RawBytesHmacVerifier,
    sign_raw_payload,
)

NOW_EPOCH = 1_796_700_000


def _verifier() -> RawBytesHmacVerifier:
    return RawBytesHmacVerifier(
        secrets_by_provider={
            "stripe": ["whsec_test_adv_01"],
            "mercado_pago": ["twl_test_adv_mp_01"],
            "pix_open_finance": ["twl_test_adv_pix_01"],
        },
        anti_replay=AntiReplayWindow(tolerance_seconds=300, clock=lambda: float(NOW_EPOCH)),
    )


def test_tampered_signature_returns_401() -> None:
    verifier = _verifier()
    raw_body = b'{"event_id":"evt_tamper","amount":"50.0000"}'
    headers = sign_raw_payload("stripe", "whsec_test_adv_01", raw_body, NOW_EPOCH)
    tampered_sig = headers["Stripe-Signature"][:-4] + "0000"

    with pytest.raises(InvalidSignatureError) as exc_info:
        verifier.verify("stripe", raw_body, {"Stripe-Signature": tampered_sig})
    assert exc_info.value.http_status == 401


def test_one_byte_whitespace_mutation_breaks_raw_bytes_hmac() -> None:
    """Proves canonicalization/re-serialization bypass is blocked prior to JSON parsing."""
    verifier = _verifier()
    original_raw = b'{"event_id":"evt_canon","amount":"100.0000"}'
    mutated_raw = b'{"event_id": "evt_canon","amount":"100.0000"}'
    headers = sign_raw_payload("stripe", "whsec_test_adv_01", original_raw, NOW_EPOCH)

    with pytest.raises(InvalidSignatureError) as exc_info:
        verifier.verify("stripe", mutated_raw, headers)
    assert exc_info.value.http_status == 401


@pytest.mark.parametrize("delta", [-301, 301])
def test_replay_and_future_timestamps_outside_300s_are_rejected(delta: int) -> None:
    verifier = _verifier()
    raw_body = b'{"event_id":"evt_replay"}'
    ts = NOW_EPOCH + delta
    headers = sign_raw_payload("pix_open_finance", "twl_test_adv_pix_01", raw_body, ts)

    with pytest.raises(ExpiredTimestampError) as exc_info:
        verifier.verify("pix_open_finance", raw_body, headers)
    assert exc_info.value.http_status == 400


@pytest.mark.parametrize("delta", [-300, 0, 300])
def test_boundary_timestamps_within_300s_are_accepted(delta: int) -> None:
    verifier = _verifier()
    raw_body = b'{"event_id":"evt_boundary"}'
    ts = NOW_EPOCH + delta
    headers = sign_raw_payload("mercado_pago", "twl_test_adv_mp_01", raw_body, ts)

    verified = verifier.verify("mercado_pago", raw_body, headers)
    assert verified.timestamp == ts


def test_payload_size_limit_256kb_enforced() -> None:
    verifier = _verifier()
    exact_limit_body = b"x" * MAX_PAYLOAD_BYTES
    headers_ok = sign_raw_payload("stripe", "whsec_test_adv_01", exact_limit_body, NOW_EPOCH)
    verified_ok = verifier.verify("stripe", exact_limit_body, headers_ok)
    assert len(verified_ok.raw_body) == MAX_PAYLOAD_BYTES

    oversized_body = b"x" * (MAX_PAYLOAD_BYTES + 1)
    headers_over = sign_raw_payload("stripe", "whsec_test_adv_01", oversized_body, NOW_EPOCH)
    with pytest.raises(PayloadTooLargeError) as exc_info:
        verifier.verify("stripe", oversized_body, headers_over)
    assert exc_info.value.http_status == 413


@pytest.mark.parametrize(
    ("provider", "live_secret"),
    [
        ("stripe", "sk_live_51SyntheticLivePattern"),
        ("stripe", "whsec_live_SyntheticLivePattern"),
        ("mercado_pago", "APP_USR-1234567890"),
    ],
)
def test_live_secret_rejected_on_verifier_init(provider: str, live_secret: str) -> None:
    with pytest.raises(LiveSecretDetectedError) as exc_info:
        RawBytesHmacVerifier(secrets_by_provider={provider: [live_secret]})
    assert exc_info.value.http_status == 400
