"""Raw-bytes constant-time HMAC-SHA256 webhook verifier."""

from __future__ import annotations

import hashlib
import hmac
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from twl_gateway.security.anti_replay import AntiReplayWindow
from twl_gateway.security.errors import (
    InvalidSignatureError,
    MissingHeaderError,
    PayloadTooLargeError,
    UnsupportedProviderError,
)
from twl_gateway.shield.path_shield import SecretGuard

ProviderProfile = Literal[
    "stripe",
    "mercado_pago",
    "mercado_pago_manifest",
    "pix_open_finance",
]

SUPPORTED_PROVIDERS: frozenset[str] = frozenset(
    {"stripe", "mercado_pago", "mercado_pago_manifest", "pix_open_finance"}
)

MAX_PAYLOAD_BYTES: int = 256 * 1024  # 262,144 bytes


@dataclass(frozen=True)
class VerifiedWebhook:
    """Immutable cryptographic verification result over exact raw request bytes."""

    provider: str
    timestamp: int
    payload_sha256: str
    raw_body: bytes
    signature_matched_version: int


def _parse_kv_signature_header(
    header_value: str,
    *,
    ts_key: str,
    sig_key: str,
) -> tuple[int, list[str]]:
    """Parse comma-separated key=value signature header without touching payload JSON."""
    timestamp: int | None = None
    signatures: list[str] = []
    for part in header_value.split(","):
        piece = part.strip()
        if "=" not in piece:
            continue
        key, val = piece.split("=", 1)
        key = key.strip()
        val = val.strip()
        if key == ts_key:
            try:
                timestamp = int(val)
            except ValueError as exc:
                raise InvalidSignatureError(
                    f"Malformed timestamp in signature header: {val}"
                ) from exc
        elif key == sig_key and val:
            signatures.append(val)

    if timestamp is None or not signatures:
        raise InvalidSignatureError("Signature header missing required timestamp or v1 digest")
    return timestamp, signatures


def _extract_signed_material(
    provider: str,
    raw_body: bytes,
    headers_lower: Mapping[str, str],
) -> tuple[int, list[str], bytes]:
    """Extract timestamp, candidate signatures, and exact signed bytes for a provider profile."""
    if provider == "stripe":
        sig_header = headers_lower.get("stripe-signature")
        if not sig_header:
            raise MissingHeaderError("Missing required header: Stripe-Signature")
        ts, sigs = _parse_kv_signature_header(sig_header, ts_key="t", sig_key="v1")
        signed_bytes = f"{ts}.".encode() + raw_body
        return ts, sigs, signed_bytes

    if provider == "mercado_pago":
        sig_header = headers_lower.get("x-signature")
        request_id = headers_lower.get("x-request-id")
        if not sig_header:
            raise MissingHeaderError("Missing required header: x-signature")
        if not request_id:
            raise MissingHeaderError("Missing required header: x-request-id")
        ts, sigs = _parse_kv_signature_header(sig_header, ts_key="ts", sig_key="v1")
        signed_bytes = f"{ts}.{request_id}.".encode() + raw_body
        return ts, sigs, signed_bytes

    if provider == "mercado_pago_manifest":
        sig_header = headers_lower.get("x-signature")
        request_id = headers_lower.get("x-request-id")
        data_id = headers_lower.get("x-data-id")
        if not sig_header:
            raise MissingHeaderError("Missing required header: x-signature")
        if not request_id:
            raise MissingHeaderError("Missing required header: x-request-id")
        if not data_id:
            raise MissingHeaderError("Missing required header: x-data-id")
        ts, sigs = _parse_kv_signature_header(sig_header, ts_key="ts", sig_key="v1")
        signed_bytes = f"id:{data_id};request-id:{request_id};ts:{ts};".encode()
        return ts, sigs, signed_bytes

    if provider == "pix_open_finance":
        ts_header = headers_lower.get("x-pix-timestamp")
        sig_header = headers_lower.get("x-pix-signature")
        if not ts_header:
            raise MissingHeaderError("Missing required header: X-Pix-Timestamp")
        if not sig_header:
            raise MissingHeaderError("Missing required header: X-Pix-Signature")
        try:
            ts = int(ts_header.strip())
        except ValueError as exc:
            raise InvalidSignatureError("Malformed X-Pix-Timestamp header") from exc
        prefix = "sha256="
        if not sig_header.startswith(prefix) or len(sig_header) <= len(prefix):
            raise InvalidSignatureError("Malformed X-Pix-Signature header; expected sha256=<hex>")
        sigs = [sig_header[len(prefix) :].strip()]
        signed_bytes = f"{ts}.".encode() + raw_body
        return ts, sigs, signed_bytes

    raise UnsupportedProviderError(f"Unsupported webhook provider profile: {provider}")


class RawBytesHmacVerifier:
    """Verifies webhook signatures in constant time strictly over raw HTTP bytes."""

    def __init__(
        self,
        secrets_by_provider: Mapping[str, Sequence[str]],
        anti_replay: AntiReplayWindow | None = None,
        max_payload_bytes: int = MAX_PAYLOAD_BYTES,
    ) -> None:
        if max_payload_bytes <= 0:
            raise ValueError("max_payload_bytes must be positive")
        validated: dict[str, tuple[str, ...]] = {}
        for provider, secrets in secrets_by_provider.items():
            if provider not in SUPPORTED_PROVIDERS:
                raise UnsupportedProviderError(f"Unsupported provider profile: {provider}")
            if not secrets:
                raise ValueError(f"At least one secret is required for provider: {provider}")
            for secret in secrets:
                SecretGuard.assert_synthetic_secret(secret)
            validated[provider] = tuple(secrets)

        self._secrets_by_provider = validated
        self._anti_replay = anti_replay if anti_replay is not None else AntiReplayWindow()
        self._max_payload_bytes = max_payload_bytes

    def verify(
        self,
        provider: str,
        raw_body: bytes,
        headers: Mapping[str, str],
    ) -> VerifiedWebhook:
        """Verify payload size, timestamp anti-replay window, and raw-bytes HMAC-SHA256."""
        if provider not in SUPPORTED_PROVIDERS or provider not in self._secrets_by_provider:
            raise UnsupportedProviderError(f"Provider not supported or configured: {provider}")

        if len(raw_body) > self._max_payload_bytes:
            raise PayloadTooLargeError(
                f"Webhook payload size {len(raw_body)} exceeds "
                f"limit {self._max_payload_bytes} bytes"
            )

        headers_lower = {k.lower(): v for k, v in headers.items()}
        ts, candidates, signed_bytes = _extract_signed_material(provider, raw_body, headers_lower)
        self._anti_replay.validate(ts)

        secrets = self._secrets_by_provider[provider]
        matched_version: int | None = None
        for idx, secret in enumerate(secrets):
            expected_hex = hmac.new(
                secret.encode("utf-8"),
                signed_bytes,
                hashlib.sha256,
            ).hexdigest()
            for candidate in candidates:
                if hmac.compare_digest(expected_hex, candidate.lower()) and matched_version is None:
                    matched_version = idx

        if matched_version is None:
            raise InvalidSignatureError("HMAC-SHA256 signature verification failed")

        return VerifiedWebhook(
            provider=provider,
            timestamp=ts,
            payload_sha256=hashlib.sha256(raw_body).hexdigest(),
            raw_body=raw_body,
            signature_matched_version=matched_version,
        )


def sign_raw_payload(
    provider: str,
    secret: str,
    raw_body: bytes,
    timestamp: int,
    *,
    request_id: str = "req_synthetic_001",
    data_id: str = "evt_synthetic_001",
) -> dict[str, str]:
    """Sign raw payload bytes deterministically for synthetic test fixtures."""
    SecretGuard.assert_synthetic_secret(secret)
    if provider == "stripe":
        signed_bytes = f"{timestamp}.".encode() + raw_body
        digest = hmac.new(secret.encode("utf-8"), signed_bytes, hashlib.sha256).hexdigest()
        return {"Stripe-Signature": f"t={timestamp},v1={digest}"}

    if provider == "mercado_pago":
        signed_bytes = f"{timestamp}.{request_id}.".encode() + raw_body
        digest = hmac.new(secret.encode("utf-8"), signed_bytes, hashlib.sha256).hexdigest()
        return {
            "x-signature": f"ts={timestamp},v1={digest}",
            "x-request-id": request_id,
        }

    if provider == "mercado_pago_manifest":
        signed_bytes = f"id:{data_id};request-id:{request_id};ts:{timestamp};".encode()
        digest = hmac.new(secret.encode("utf-8"), signed_bytes, hashlib.sha256).hexdigest()
        return {
            "x-signature": f"ts={timestamp},v1={digest}",
            "x-request-id": request_id,
            "x-data-id": data_id,
        }

    if provider == "pix_open_finance":
        signed_bytes = f"{timestamp}.".encode() + raw_body
        digest = hmac.new(secret.encode("utf-8"), signed_bytes, hashlib.sha256).hexdigest()
        return {
            "X-Pix-Timestamp": str(timestamp),
            "X-Pix-Signature": f"sha256={digest}",
        }

    raise UnsupportedProviderError(f"Unsupported provider profile: {provider}")
