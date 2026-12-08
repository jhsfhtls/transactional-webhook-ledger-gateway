# ADR-005: Multi-Timezone D+1 Settlement Reconciliation

- **Status:** Accepted
- **Date:** 2026-12-08

## Context
Daily settlement cutoffs vary by acquirer and business unit (`America/Manaus` UTC-4, `America/Sao_Paulo` UTC-3, `UTC`). Mixing naive timestamps with local settlement dates causes false mismatches around midnight.

## Decision
1. Persist all timestamps internally in canonical UTC ISO-8601.
2. Compute D+1 settlement windows using explicit IANA timezones via Python `zoneinfo` backed by pinned `tzdata`.
3. Classify every settlement record deterministically as `MATCHED`, `MISSING_IN_LEDGER`, `MISSING_IN_SETTLEMENT`, `FEE_DRIFT`, or `AMOUNT_MISMATCH`.

## Consequences
- 100% deterministic boundary accuracy for late-night transactions across `America/Manaus`, `America/Sao_Paulo`, and `UTC`.
