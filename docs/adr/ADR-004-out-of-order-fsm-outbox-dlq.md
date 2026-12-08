# ADR-004: Out-of-Order Payment FSM, Transactional Outbox & Audited DLQ

- **Status:** Accepted
- **Date:** 2026-12-08

## Context
Payment providers deliver webhooks at-least-once and out of order (e.g., `refund.succeeded` arriving before `payment.captured`). Publishing side-effects outside the ledger commit creates dual-write inconsistencies.

## Decision
1. Model payment lifecycle transitions explicitly (`CREATED -> AUTHORIZED -> CAPTURED -> PARTIALLY_REFUNDED | REFUNDED | DISPUTED -> SETTLED`) guarded by optimistic `version` checks.
2. Defer events whose prerequisite state has not yet materialized into `DEFERRED_OUT_OF_ORDER` with bounded retry scheduling (`max_defer_attempts = 5`).
3. Move exhausted or unrecoverable events to `dead_letter_queue` with idempotent CLI/SDK replay (`twl dlq replay`).
4. Insert domain events into `transactional_outbox` inside the exact same ACID SQL transaction as the ledger commit, dispatching with exponential backoff + jitter.

## Consequences
- Deterministic convergence regardless of webhook arrival permutation and zero dual-write drift.
