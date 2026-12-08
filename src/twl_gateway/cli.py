"""Typer CLI `twl` delegating directly to WebhookLedgerGateway."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated

import typer

from twl_gateway.sdk import DEFAULT_SYNTHETIC_SECRETS, WebhookLedgerGateway

app = typer.Typer(name="twl", no_args_is_help=True, help="Transactional Webhook Ledger CLI.")
ledger_app = typer.Typer(name="ledger", no_args_is_help=True, help="Ledger queries and audit.")
dlq_app = typer.Typer(name="dlq", no_args_is_help=True, help="Dead-Letter Queue operations.")
app.add_typer(ledger_app, name="ledger")
app.add_typer(dlq_app, name="dlq")


def _emit(data: object) -> None:
    typer.echo(json.dumps(data, sort_keys=True))


@app.command("ingest-webhook")
def ingest_webhook_cmd(
    provider: Annotated[str, typer.Option("--provider", help="Webhook provider profile.")],
    payload: Annotated[str, typer.Option("--payload", help="Raw JSON string payload.")],
    headers_json: Annotated[str, typer.Option("--headers-json", help="JSON object of headers.")],
    db_path: Annotated[Path | None, typer.Option("--db-path")] = None,
    secret: Annotated[str | None, typer.Option("--secret")] = None,
    event_id: Annotated[str | None, typer.Option("--event-id")] = None,
    aggregate_id: Annotated[str | None, typer.Option("--aggregate-id")] = None,
    event_type: Annotated[str | None, typer.Option("--event-type")] = None,
) -> None:
    """Verify raw-bytes HMAC and ingest a webhook into the durable inbox."""
    secrets = dict(DEFAULT_SYNTHETIC_SECRETS)
    if secret is not None:
        secrets[provider] = (secret,)
    raw_headers = json.loads(headers_json)
    headers = {str(k): str(v) for k, v in raw_headers.items()}
    with WebhookLedgerGateway(db_path, secrets_by_provider=secrets) as gw:
        res = gw.ingest_webhook(
            provider=provider,
            raw_body=payload.encode("utf-8"),
            headers=headers,
            provider_event_id=event_id,
            aggregate_id=aggregate_id,
            event_type=event_type,
        )
    _emit(res)


@app.command("process-inbox")
def process_inbox_cmd(
    db_path: Annotated[Path | None, typer.Option("--db-path")] = None,
    worker_id: Annotated[str, typer.Option("--worker-id")] = "worker-1",
    limit: Annotated[int, typer.Option("--limit")] = 50,
) -> None:
    """Process due pending and out-of-order deferred inbox events."""
    with WebhookLedgerGateway(db_path) as gw:
        _emit(gw.process_inbox(worker_id=worker_id, limit=limit))


@ledger_app.command("balance")
def ledger_balance_cmd(
    db_path: Annotated[Path | None, typer.Option("--db-path")] = None,
    account: Annotated[str | None, typer.Option("--account")] = None,
    currency: Annotated[str, typer.Option("--currency")] = "BRL",
) -> None:
    """Query account balance or full trial balance."""
    with WebhookLedgerGateway(db_path) as gw:
        _emit(gw.ledger_balance(account_code=account, currency=currency))


@ledger_app.command("verify")
def ledger_verify_cmd(
    db_path: Annotated[Path | None, typer.Option("--db-path")] = None,
) -> None:
    """Verify ledger SHA-256 hash-chain integrity offline."""
    with WebhookLedgerGateway(db_path) as gw:
        _emit(gw.ledger_verify())


@app.command("reconcile")
def reconcile_cmd(
    file: Annotated[Path, typer.Option("--file", help="Settlement CSV or JSON path.")],
    date_str: Annotated[str, typer.Option("--date", help="Settlement date YYYY-MM-DD.")],
    timezone: Annotated[str, typer.Option("--timezone")] = "America/Manaus",
    currency: Annotated[str, typer.Option("--currency")] = "BRL",
    db_path: Annotated[Path | None, typer.Option("--db-path")] = None,
) -> None:
    """Run D+1 multi-timezone settlement reconciliation."""
    with WebhookLedgerGateway(db_path) as gw:
        _emit(
            gw.reconcile(
                file, settlement_date=date_str, timezone_name=timezone, currency=currency
            )
        )


@dlq_app.command("list")
def dlq_list_cmd(
    db_path: Annotated[Path | None, typer.Option("--db-path")] = None,
    status: Annotated[str | None, typer.Option("--status")] = None,
) -> None:
    """List Dead-Letter Queue entries."""
    with WebhookLedgerGateway(db_path) as gw:
        _emit(gw.dlq_list(status=status))


@dlq_app.command("replay")
def dlq_replay_cmd(
    event_id: Annotated[str, typer.Option("--event-id")],
    db_path: Annotated[Path | None, typer.Option("--db-path")] = None,
) -> None:
    """Idempotently replay a dead-lettered event."""
    with WebhookLedgerGateway(db_path) as gw:
        _emit(gw.dlq_replay(event_id))


@app.command("chaos-test")
def chaos_test_cmd(
    work_dir: Annotated[Path, typer.Option("--work-dir")],
    concurrency: Annotated[int, typer.Option("--concurrency")] = 100,
    seed: Annotated[int, typer.Option("--seed")] = 42,
    eval_output: Annotated[Path | None, typer.Option("--eval-output")] = None,
) -> None:
    """Execute 100x chaos concurrency stress suite and optional eval JSON export."""
    with WebhookLedgerGateway(work_dir / "gateway_meta.db") as gw:
        _emit(gw.chaos_test(work_dir, concurrency=concurrency, seed=seed, eval_output=eval_output))
