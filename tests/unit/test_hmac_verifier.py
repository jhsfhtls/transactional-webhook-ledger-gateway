"""Unit tests for RawBytesHmacVerifier and AntiReplayWindow."""

from __future__ import annotations

import hashlib

import pytest

from twl_gateway.security import (
    AntiReplayWindow,
    InvalidSignatureError,
    MissingHeaderError,
    RawBytesHmacVerifier,
    UnsupportedProviderError,
    sign_raw_payload,
)

NOW_EPOCH = 1_796_700_000


def _build_verifier() -> RawBytesHmacVerifier:
    return RawBytesHmacVerifier(
        secrets_by_provider={
            "stripe": ["whsec_test_primary", "whsec_test_secondary"],
            "mercado_pago": ["twl_test_mp_raw_01"],
            "mercado_pago_manifest": ["twl_test_mp_manifest_01"],
            "pix_open_finance": ["twl_test_pix_01"],
        },
        anti_replay=AntiReplayWindow(tolerance_seconds=300, clock=lambda: float(NOW_EPOCH)),
    )


@pytest.mark.parametrize(
    ("provider", "secret"),
    [
        ("stripe", "whsec_test_primary"),
        ("mercado_pago", "twl_test_mp_raw_01"),
        ("mercado_pago_manifest", "twl_test_mp_manifest_01"),
        ("pix_open_finance", "twl_test_pix_01"),
    ],
)
def test_verify_valid_signature_for_all_profiles(provider: str, secret: str) -> None:
    verifier = _build_verifier()
    raw_body = b'{"event_id":"evt_001","amount":"100.0000"}'
    headers = sign_raw_payload(provider, secret, raw_body, NOW_EPOCH)

    result = verifier.verify(provider, raw_body, headers)

    assert result.provider == provider
    assert result.timestamp == NOW_EPOCH
    assert result.raw_body == raw_body
    assert result.payload_sha256 == hashlib.sha256(raw_body).hexdigest()
    assert result.signature_matched_version == 0


def test_secret_rotation_matches_secondary_secret_and_case_insensitive_headers() -> None:
    verifier = _build_verifier()
    raw_body = b'{"event_id":"evt_rot_02"}'
    signed = sign_raw_payload("stripe", "whsec_test_secondary", raw_body, NOW_EPOCH - 15)
    lowered_headers = {k.lower(): v for k, v in signed.items()}

    result = verifier.verify("stripe", raw_body, lowered_headers)
    assert result.signature_matched_version == 1


def test_missing_headers_and_unsupported_provider() -> None:
    verifier = _build_verifier()
    raw_body = b'{"event_id":"evt_missing"}'

    with pytest.raises(MissingHeaderError) as exc_missing:
        verifier.verify("stripe", raw_body, {})
    assert exc_missing.value.http_status == 400

    with pytest.raises(MissingHeaderError):
        verifier.verify("mercado_pago", raw_body, {"x-signature": f"ts={NOW_EPOCH},v1=abc"})

    with pytest.raises(MissingHeaderError):
        verifier.verify(
            "mercado_pago_manifest",
            raw_body,
            {"x-signature": f"ts={NOW_EPOCH},v1=abc", "x-request-id": "req_1"},
        )

    with pytest.raises(MissingHeaderError):
        verifier.verify("pix_open_finance", raw_body, {"X-Pix-Timestamp": str(NOW_EPOCH)})

    with pytest.raises(UnsupportedProviderError) as exc_provider:
        verifier.verify("unknown_psp", raw_body, {})
    assert exc_provider.value.http_status == 400


def test_malformed_signature_headers_raise_401() -> None:
    verifier = _build_verifier()
    raw_body = b'{"event_id":"evt_bad_hdr"}'

    with pytest.raises(InvalidSignatureError) as exc_stripe:
        verifier.verify("stripe", raw_body, {"Stripe-Signature": "t=not_int,v1=abc"})
    assert exc_stripe.value.http_status == 401

    with pytest.raises(InvalidSignatureError):
        verifier.verify(
            "pix_open_finance",
            raw_body,
            {"X-Pix-Timestamp": str(NOW_EPOCH), "X-Pix-Signature": "md5=deadbeef"},
        )
