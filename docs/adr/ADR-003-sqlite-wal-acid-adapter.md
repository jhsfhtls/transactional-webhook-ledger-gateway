# ADR-003: SQLite WAL ACID Storage & PostgreSQL FOR UPDATE Adapter Contract

- **Status:** Accepted
- **Date:** 2026-12-08

## Context
Concurrent webhook deliveries for the same payment can cause double-spends or `SQLITE_BUSY` failures unless write transactions and entity locks are strictly serialized (`POP_T_017`, `POP_T_112`).

## Decision
1. Default local/embedded persistence uses SQLite configured with `journal_mode=WAL`, `synchronous=FULL`, `foreign_keys=ON`, and `busy_timeout=5000`.
2. Write transactions acquire `BEGIN IMMEDIATE` to serialize writers cleanly without mid-transaction upgrade deadlocks.
3. Define a `DatabaseAdapter` protocol whose locking semantics align with PostgreSQL `SELECT ... FOR UPDATE` for drop-in production portability.
4. Isolate per-entity concurrency via durable `aggregate_leases` rows keyed by `payment_id` (`POP_T_190`).

## Consequences
- Zero-dependency deterministic concurrency verification locally with a clean migration path to PostgreSQL.
