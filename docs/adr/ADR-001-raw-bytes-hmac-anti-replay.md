# ADR-001: Raw-Bytes HMAC-SHA256 Verification & Anti-Replay Window

- **Status:** Accepted
- **Date:** 2026-12-08

## Context
Deserializing and re-serializing webhook JSON payloads before signature verification exposes gateways to canonicalization bypasses, whitespace drift, and parser-level denial-of-service. Naive string comparisons also leak timing side-channels, and omitting timestamp checks enables replay attacks.

## Decision
1. Enforce a hard payload ceiling of `256 KB` (`262,144` bytes) prior to parsing.
2. Verify `HMAC-SHA256` strictly over exact raw HTTP request bytes using constant-time `hmac.compare_digest` before any `json.loads` call.
3. Enforce a deterministic anti-replay window of `±300` seconds around current UTC epoch time.
4. Support `stripe` (`Stripe-Signature`), `mercado_pago` (raw-bytes default), `mercado_pago_manifest` (optional header-only `id:<x-data-id>;request-id:<x-request-id>;ts:<ts>;`), and `pix_open_finance` (`X-Pix-Timestamp` + `X-Pix-Signature`).
5. Support multiple active secrets per provider for zero-downtime key rotation and reject live production key prefixes via `SecretGuard`.

## Consequences
- Zero canonicalization bypass surface and constant-time verification.
- Callers passing `mercado_pago_manifest` must supply `x-data-id` in headers so body parsing remains unnecessary prior to signature verification.
