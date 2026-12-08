"""FastAPI REST service bound to 127.0.0.1:8070 by default."""

from __future__ import annotations

from pathlib import Path

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, ConfigDict, StrictInt, StrictStr

from twl_gateway import __version__
from twl_gateway.inbox import PayloadTamperingConflictError
from twl_gateway.ledger import FloatNotAllowedError, UnknownAccountError
from twl_gateway.sdk import WebhookLedgerGateway
from twl_gateway.security import WebhookSecurityError

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8070


class ProcessInboxRequest(BaseModel):
    """Strict schema for processing pending inbox messages."""

    model_config = ConfigDict(extra="forbid")
    worker_id: StrictStr = "worker-1"
    limit: StrictInt = 50


class ReconcileRequest(BaseModel):
    """Strict schema for D+1 settlement reconciliation requests."""

    model_config = ConfigDict(extra="forbid")
    file_path: StrictStr
    settlement_date: StrictStr
    timezone_name: StrictStr = "America/Manaus"
    currency: StrictStr = "BRL"


def create_app(gateway: WebhookLedgerGateway) -> FastAPI:
    """Create FastAPI application delegating to WebhookLedgerGateway."""
    api = FastAPI(title="Transactional Webhook Ledger Gateway", version=__version__)

    @api.get("/api/v1/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "version": __version__}

    @api.post("/api/v1/webhooks/{provider}")
    async def ingest_webhook(provider: str, request: Request) -> dict[str, object]:
        raw_body = await request.body()
        headers = dict(request.headers)
        try:
            return gateway.ingest_webhook(
                provider=provider,
                raw_body=raw_body,
                headers=headers,
                provider_event_id=headers.get("x-event-id"),
                aggregate_id=headers.get("x-aggregate-id"),
                event_type=headers.get("x-event-type"),
            )
        except WebhookSecurityError as exc:
            raise HTTPException(status_code=exc.http_status, detail=exc.error_code) from exc
        except PayloadTamperingConflictError as exc:
            raise HTTPException(status_code=409, detail=exc.error_code) from exc
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @api.post("/api/v1/inbox/process")
    def process_inbox(body: ProcessInboxRequest) -> dict[str, object]:
        return gateway.process_inbox(worker_id=body.worker_id, limit=body.limit)

    @api.get("/api/v1/ledger/balance")
    def ledger_balance(
        account_code: str | None = None, currency: str = "BRL"
    ) -> dict[str, object]:
        try:
            return gateway.ledger_balance(account_code=account_code, currency=currency)
        except (UnknownAccountError, ValueError) as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @api.get("/api/v1/ledger/verify")
    def ledger_verify() -> dict[str, object]:
        return gateway.ledger_verify()

    @api.post("/api/v1/reconcile")
    def reconcile(body: ReconcileRequest) -> dict[str, object]:
        try:
            return gateway.reconcile(
                Path(body.file_path),
                settlement_date=body.settlement_date,
                timezone_name=body.timezone_name,
                currency=body.currency,
            )
        except (FloatNotAllowedError, ValueError) as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @api.get("/api/v1/dlq")
    def dlq_list(status: str | None = None) -> dict[str, object]:
        return gateway.dlq_list(status=status)

    @api.post("/api/v1/dlq/{provider_event_id}/replay")
    def dlq_replay(provider_event_id: str) -> dict[str, object]:
        try:
            return gateway.dlq_replay(provider_event_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    return api


def run_server(
    db_path: Path | None = None,
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
) -> None:
    """Run Uvicorn HTTP server bound to 127.0.0.1:8070 by default."""
    with WebhookLedgerGateway(db_path) as gw:
        uvicorn.run(create_app(gw), host=host, port=port)
