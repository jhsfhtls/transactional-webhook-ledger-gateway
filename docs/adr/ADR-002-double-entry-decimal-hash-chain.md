# ADR-002: Immutable Double-Entry DECIMAL(18,4) Ledger & SHA-256 Hash-Chain

- **Status:** Accepted
- **Date:** 2026-12-08

## Context
Mutating an account `balance` column in place with IEEE-754 `float` introduces rounding drift, loses audit lineage, and fails financial reconciliation controls (`POP_B_180`).

## Decision
1. Store and compute all monetary values using `decimal.Decimal` quantized to `DECIMAL(18,4)` with `ROUND_HALF_EVEN`; reject any `float` input explicitly.
2. Store lossless minor subunits as integers at `10^4` scale (`1.0000` = `10_000` subunits) alongside `DECIMAL(18,4)` strings, and expose a `to_cents()` rounding helper (`ROUND_HALF_EVEN`) for settlement files and display.
3. Enforce double-entry invariance on every transaction: `sum(debits) == sum(credits)`.
4. Enforce append-only immutability via database triggers blocking `UPDATE` and `DELETE`; corrections post compensating reversal transactions linked via `reverses_tx_id`.
5. Link every transaction in a `SHA-256` hash-chain (`tx_hash = SHA256(canonical_header || sorted_lines || prev_tx_hash)`).

## Consequences
- Exact bijective representation between `DECIMAL(18,4)` and integer subunits without intermediate rounding.
- Offline tamper detection across the full transaction history.
