# transactional-webhook-ledger-gateway

**Stateless Open-Core Transactional Webhook Gateway, Immutable Double-Entry `DECIMAL(18,4)` Ledger, Out-of-Order FSM, Outbox/DLQ, and D+1 Multi-Timezone Reconciliation Engine.**

## Key Guarantees

- **Raw-Bytes Edge Security (`POP_T_139`):** Constant-time `HMAC-SHA256` verification (`hmac.compare_digest`) strictly over raw HTTP bytes prior to JSON parsing, `256 KB` payload ceiling, `±300s` anti-replay window, key rotation, and synthetic-only `SecretGuard`.
- **Immutable Double-Entry Ledger (`POP_B_180`):** Exact `DECIMAL(18,4)` (`ROUND_HALF_EVEN`) + lossless `10^4` integer subunits (`0` binary `float`), `sum(debits) == sum(credits)`, SQLite `BEFORE UPDATE`/`BEFORE DELETE` triggers, and `SHA-256` hash-chain (`twl ledger verify`).
- **Out-of-Order Resilience & Zero Dual-Write (`POP_T_190`):** Durable `WebhookInbox`, exclusive `AggregateLeaseLock`, optimistic versioned payment FSM (`DEFERRED_OUT_OF_ORDER`), atomic `TransactionalOutbox` with exponential backoff + jitter, and audited `DLQ` replay.
- **Multi-Timezone D+1 Reconciliation & 100x Chaos Proof:** Explicit `America/Manaus`, `America/Sao_Paulo`, and `UTC` cutoffs plus `ChaosHarness` proving `0` double-spend under 100 concurrent threads.

## Architecture

```mermaid
flowchart LR
    WH["Signed Webhook"] --> HMAC["RawBytesHmacVerifier<br/>compare_digest + 300s"]
    HMAC --> INBOX[("WebhookInbox SQLite WAL<br/>Unique provider+event_id")]
    INBOX --> FSM["Out-of-Order Payment FSM<br/>Lease + Optimistic Version"]
    FSM --> LEDGER[("DoubleEntryLedger<br/>DECIMAL 18,4 + SHA-256 Chain")]
    LEDGER --> OUTBOX[("TransactionalOutbox")]
    LEDGER --> RECON["SettlementReconciler D+1<br/>Manaus / SP / UTC"]
    RECON --> GW["WebhookLedgerGateway<br/>SDK = CLI = FastAPI = MCP"]
```

## Quickstart (`.venv`)

```powershell
uv venv .venv --python 3.12
uv pip install --python .venv\Scripts\python.exe -e ".[dev]"
.venv\Scripts\ruff.exe check .
.venv\Scripts\mypy.exe --strict src tests scripts
.venv\Scripts\pytest.exe --cov=twl_gateway --cov-fail-under=90 -v
```

## 4-Interface Parity (`SDK == CLI == FastAPI == MCP`)

### 1. Python SDK
```python
from pathlib import Path
from twl_gateway import WebhookLedgerGateway

with WebhookLedgerGateway(Path.home() / ".twl-gateway" / "demo.db") as gw:
    print(gw.ledger_verify())
```

### 2. CLI (`twl`)
```powershell
twl ledger balance --currency BRL
twl ledger verify
twl reconcile --file settlement.json --date 2026-12-08 --timezone America/Manaus
twl chaos-test --work-dir C:\Temp\twl-chaos --concurrency 100
```

### 3. REST API (`FastAPI` bound to `127.0.0.1:8070`)
```python
from twl_gateway.api import run_server
run_server()  # binds 127.0.0.1:8070
```
Endpoints: `GET /api/v1/health`, `POST /api/v1/webhooks/{provider}`, `POST /api/v1/inbox/process`, `GET /api/v1/ledger/balance`, `GET /api/v1/ledger/verify`, `POST /api/v1/reconcile`, `GET /api/v1/dlq`, `POST /api/v1/dlq/{event_id}/replay`.

### 4. MCP Server (`twl-mcp` stdio, read-only)
Exposes `twl_ledger_balance`, `twl_ledger_verify`, `twl_dlq_list`, and `twl_reconcile_summary`, rejecting binary `float` arguments (`-32602`) and wrapping all responses inside `<untrusted_data>...</untrusted_data>`.
