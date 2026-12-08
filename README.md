# transactional-webhook-ledger-gateway

> **Stateless Open-Core Transactional Webhook Gateway:** Immutable Double-Entry `DECIMAL(18,4)` Ledger, Out-of-Order Payment FSM, Atomic Outbox/DLQ, and D+1 Multi-Timezone Reconciliation Engine (`Python`, `SQLite WAL`, `FastAPI`, `MCP`).

---

## 1. Key Guarantees

- **Raw-Bytes Edge Security:** Constant-time `HMAC-SHA256` verification (`hmac.compare_digest`) strictly over raw HTTP bytes prior to JSON parsing, `256 KB` payload ceiling, `±300s` anti-replay window, key rotation, and synthetic-only `SecretGuard`.
- **Immutable Double-Entry Ledger:** Exact `DECIMAL(18,4)` (`ROUND_HALF_EVEN`) + lossless `10^4` integer subunits (`0` binary `float`), `sum(debits) == sum(credits)`, SQLite `BEFORE UPDATE`/`BEFORE DELETE` triggers, and `SHA-256` hash-chain (`twl ledger verify`).
- **Out-of-Order Resilience & Zero Dual-Write:** Durable `WebhookInbox`, exclusive `AggregateLeaseLock`, optimistic versioned payment FSM (`DEFERRED_OUT_OF_ORDER`), atomic `TransactionalOutbox` with exponential backoff + jitter, and audited `DLQ` replay.
- **Multi-Timezone D+1 Reconciliation & 100x Chaos Proof:** Explicit `America/Manaus`, `America/Sao_Paulo`, and `UTC` cutoffs plus `ChaosHarness` proving `0` double-spend under 100 concurrent threads.

---

## 2. Architecture

```mermaid
flowchart LR
    WH["Signed Webhook"] --> HMAC["RawBytesHmacVerifier (compare_digest + 300s)"]
    HMAC --> INBOX[("WebhookInbox SQLite WAL (Unique provider+event_id)")]
    INBOX --> FSM["Out-of-Order Payment FSM (Lease + Optimistic Version)"]
    FSM --> LEDGER[("DoubleEntryLedger (DECIMAL 18,4 + SHA-256 Chain)")]
    LEDGER --> OUTBOX[("TransactionalOutbox")]
    LEDGER --> RECON["SettlementReconciler D+1 (Manaus / SP / UTC)"]
    RECON --> GW["WebhookLedgerGateway (SDK = CLI = FastAPI = MCP)"]
```

---

## 3. Quickstart & Verification Gates

```bash
python -m venv .venv
source .venv/bin/activate  # Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

ruff check .
mypy --strict src tests scripts
pytest --cov=twl_gateway --cov-fail-under=90 -v
```

### 4-Interface Parity (`SDK == CLI == FastAPI == MCP`)

- **Python SDK:**
  ```python
  from pathlib import Path
  from twl_gateway import WebhookLedgerGateway

  with WebhookLedgerGateway(Path.home() / ".twl-gateway" / "demo.db") as gw:
      print(gw.ledger_verify())
  ```
- **CLI (`twl`):**
  ```bash
  twl ledger balance --currency BRL
  twl ledger verify
  twl reconcile --file settlement.json --date 2026-12-08 --timezone America/Manaus
  twl chaos-test --work-dir /tmp/twl-chaos --concurrency 100
  ```
- **REST API (`FastAPI` bound to `127.0.0.1:8070`):**
  ```python
  from twl_gateway.api import run_server
  run_server()  # binds 127.0.0.1:8070
  ```
  Endpoints: `GET /api/v1/health`, `POST /api/v1/webhooks/{provider}`, `POST /api/v1/inbox/process`, `GET /api/v1/ledger/balance`, `GET /api/v1/ledger/verify`, `POST /api/v1/reconcile`, `GET /api/v1/dlq`, `POST /api/v1/dlq/{event_id}/replay`.
- **MCP Server (`twl-mcp` stdio, read-only):** Exposes `twl_ledger_balance`, `twl_ledger_verify`, `twl_dlq_list`, and `twl_reconcile_summary`, rejecting binary `float` arguments (`-32602`) and wrapping responses in `<untrusted_data>`.

---

## 4. Repository Map

| Path | Purpose |
| :--- | :--- |
| [`docs/`](docs/) | Architecture notes, FSM transitions, and reconciliation specs |
| [`catalog/`](catalog/) | Declarative settlement, provider, and event policy configs |
| [`src/twl_gateway/`](src/twl_gateway/) | Core gateway (`security`, `inbox`, `fsm`, `ledger`, `outbox`, `reconciler`, SDK, CLI, API, `twl-mcp`) |
| [`scripts/`](scripts/) & [`tests/`](tests/) | Environment bootstrap utilities and unit/chaos `pytest` suite |
