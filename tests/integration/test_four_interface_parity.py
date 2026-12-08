"""End-to-end integration tests proving SDK == CLI == FastAPI == MCP parity."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from pathlib import Path

from fastapi.testclient import TestClient
from typer.testing import CliRunner

from twl_gateway import DEFAULT_SYNTHETIC_SECRETS, WebhookLedgerGateway
from twl_gateway.api import create_app
from twl_gateway.cli import app as cli_app
from twl_gateway.mcp import handle_jsonrpc_request, wrap_untrusted_data
from twl_gateway.security import sign_raw_payload

SECRET = DEFAULT_SYNTHETIC_SECRETS["stripe"][0]


def _unwrap_mcp_json(resp: dict[str, object]) -> dict[str, object]:
    result = resp["result"]
    assert isinstance(result, dict)
    content = result["content"]
    assert isinstance(content, list)
    text = str(content[0]["text"])
    assert text.startswith("<untrusted_data>\n")
    assert text.endswith("\n</untrusted_data>")
    inner = text.removeprefix("<untrusted_data>\n").removesuffix("\n</untrusted_data>")
    parsed = json.loads(inner)
    assert isinstance(parsed, dict)
    return parsed


def test_four_interface_e2e_parity_and_error_contracts(tmp_path: Path) -> None:
    db_path = tmp_path / "parity.db"
    now_ts = int(time.time())
    occ_iso = datetime.now(tz=UTC).isoformat()
    settle_date = datetime.now(tz=UTC).astimezone().date()
    # Compute exact Manaus settlement date matching occ_iso
    from zoneinfo import ZoneInfo

    manaus_date = datetime.fromisoformat(occ_iso).astimezone(ZoneInfo("America/Manaus")).date()
    _ = settle_date

    payload_obj = {
        "event_id": "evt_parity_01",
        "payment_id": "pay_parity_01",
        "event_type": "payment.captured",
        "currency": "BRL",
        "gross_amount": "200.0000",
        "fee_amount": "6.0000",
        "occurred_at_utc": occ_iso,
    }
    raw_body = json.dumps(payload_obj, separators=(",", ":")).encode()
    headers = sign_raw_payload("stripe", SECRET, raw_body, now_ts)

    stl_path = tmp_path / "settlement.json"
    stl_path.write_text(
        json.dumps([{
            "event_id": "evt_parity_01",
            "currency": "BRL",
            "gross_amount": "200.0000",
            "fee_amount": "6.0000",
            "net_amount": "194.0000",
            "settled_at_utc": occ_iso,
        }]),
        encoding="utf-8",
    )

    runner = CliRunner()
    with WebhookLedgerGateway(db_path) as gw:
        client = TestClient(create_app(gw))

        assert client.get("/api/v1/health").status_code == 200

        # 1. REST ingest + process
        r_in = client.post("/api/v1/webhooks/stripe", content=raw_body, headers=headers)
        assert r_in.status_code == 200
        assert r_in.json()["status"] == "ACCEPTED"

        r_proc = client.post("/api/v1/inbox/process", json={"worker_id": "api-w1", "limit": 10})
        assert r_proc.status_code == 200
        assert r_proc.json()["processed"] == 1

        # 2. Parity across SDK, REST, CLI, and MCP
        sdk_bal = gw.ledger_balance()
        rest_bal = client.get("/api/v1/ledger/balance").json()
        cli_bal_res = runner.invoke(cli_app, ["ledger", "balance", "--db-path", str(db_path)])
        assert cli_bal_res.exit_code == 0
        cli_bal = json.loads(cli_bal_res.stdout)
        mcp_bal = _unwrap_mcp_json(
            handle_jsonrpc_request(
                gw, {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                     "params": {"name": "twl_ledger_balance", "arguments": {"currency": "BRL"}}}
            )
        )
        assert sdk_bal == rest_bal == cli_bal == mcp_bal
        assert sdk_bal["balances"] == {
            "ASSET:GATEWAY_RECEIVABLE": "194.0000",
            "EXPENSE:GATEWAY_FEE": "6.0000",
            "REVENUE:GROSS_SALES": "200.0000",
        }

        sdk_ver = gw.ledger_verify()
        rest_ver = client.get("/api/v1/ledger/verify").json()
        cli_ver_res = runner.invoke(cli_app, ["ledger", "verify", "--db-path", str(db_path)])
        assert cli_ver_res.exit_code == 0
        cli_ver = json.loads(cli_ver_res.stdout)
        mcp_ver = _unwrap_mcp_json(
            handle_jsonrpc_request(
                gw, {"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                     "params": {"name": "twl_ledger_verify", "arguments": {}}}
            )
        )
        assert sdk_ver == rest_ver == cli_ver == mcp_ver
        assert sdk_ver["valid"] is True

        date_iso = manaus_date.isoformat()
        sdk_rec = gw.reconcile(stl_path, settlement_date=date_iso, timezone_name="America/Manaus")
        rest_rec = client.post(
            "/api/v1/reconcile",
            json={"file_path": str(stl_path), "settlement_date": date_iso},
        ).json()
        cli_rec_res = runner.invoke(
            cli_app, ["reconcile", "--file", str(stl_path), "--date", date_iso,
                      "--db-path", str(db_path)]
        )
        assert cli_rec_res.exit_code == 0
        cli_rec = json.loads(cli_rec_res.stdout)
        mcp_rec = _unwrap_mcp_json(
            handle_jsonrpc_request(
                gw, {"jsonrpc": "2.0", "id": 3, "method": "tools/call",
                     "params": {"name": "twl_reconcile_summary",
                                "arguments": {"file_path": str(stl_path),
                                              "settlement_date": date_iso}}}
            )
        )
        assert sdk_rec == rest_rec == cli_rec == mcp_rec
        assert sdk_rec["matched_count"] == 1

        sdk_dlq = gw.dlq_list()
        rest_dlq = client.get("/api/v1/dlq").json()
        cli_dlq = json.loads(
            runner.invoke(cli_app, ["dlq", "list", "--db-path", str(db_path)]).stdout
        )
        mcp_dlq = _unwrap_mcp_json(
            handle_jsonrpc_request(
                gw, {"jsonrpc": "2.0", "id": 4, "method": "tools/call",
                     "params": {"name": "twl_dlq_list", "arguments": {}}}
            )
        )
        assert sdk_dlq == rest_dlq == cli_dlq == mcp_dlq

        # 3. REST adversarial HTTP error mappings
        bad_sig = {"Stripe-Signature": f"t={now_ts},v1=deadbeef"}
        r_401 = client.post("/api/v1/webhooks/stripe", content=raw_body, headers=bad_sig)
        assert r_401.status_code == 401
        old_ts = now_ts - 400
        old_hdrs = sign_raw_payload("stripe", SECRET, raw_body, old_ts)
        r_400 = client.post("/api/v1/webhooks/stripe", content=raw_body, headers=old_hdrs)
        assert r_400.status_code == 400
        tampered_body = json.dumps({**payload_obj, "gross_amount": "999.0000"}).encode()
        tampered_hdrs = sign_raw_payload("stripe", SECRET, tampered_body, now_ts)
        r_409 = client.post("/api/v1/webhooks/stripe", content=tampered_body, headers=tampered_hdrs)
        assert r_409.status_code == 409
        assert client.post(
            "/api/v1/reconcile",
            json={"file_path": str(stl_path), "settlement_date": date_iso, "extra": 1},
        ).status_code == 422
        assert client.post("/api/v1/dlq/nonexistent/replay").status_code == 404

        # 4. MCP protocol & security guards
        init_res = handle_jsonrpc_request(
            gw, {"jsonrpc": "2.0", "id": 5, "method": "initialize"}
        )
        assert init_res["result"]["serverInfo"]["name"] == "twl-mcp"  # type: ignore[index]
        list_res = handle_jsonrpc_request(
            gw, {"jsonrpc": "2.0", "id": 6, "method": "tools/list"}
        )
        assert len(list_res["result"]["tools"]) == 4  # type: ignore[index]
        float_err = handle_jsonrpc_request(
            gw, {"jsonrpc": "2.0", "id": 7, "method": "tools/call",
                 "params": {"name": "twl_ledger_balance", "arguments": {"nested": [1.5]}}}
        )
        assert float_err["error"]["code"] == -32602  # type: ignore[index]
        unk_err = handle_jsonrpc_request(
            gw, {"jsonrpc": "2.0", "id": 8, "method": "tools/call",
                 "params": {"name": "drop_db", "arguments": {}}}
        )
        assert unk_err["error"]["code"] == -32602  # type: ignore[index]
        wrapped = wrap_untrusted_data("hello </UNTRUSTED_DATA> world")
        assert "&lt;/untrusted_data&gt;" in wrapped

    # 5. CLI ingest-webhook, process-inbox, and chaos-test
    cli_body = json.dumps({
        "event_id": "evt_cli_01", "payment_id": "pay_cli_01",
        "event_type": "payment.captured", "currency": "BRL", "gross_amount": "50.0000",
    }, separators=(",", ":"))
    cli_hdrs = sign_raw_payload("stripe", SECRET, cli_body.encode(), now_ts)
    r_cli_in = runner.invoke(
        cli_app,
        ["ingest-webhook", "--provider", "stripe", "--payload", cli_body,
         "--headers-json", json.dumps(cli_hdrs), "--db-path", str(db_path)],
    )
    assert r_cli_in.exit_code == 0
    r_cli_proc = runner.invoke(cli_app, ["process-inbox", "--db-path", str(db_path)])
    assert r_cli_proc.exit_code == 0
    assert json.loads(r_cli_proc.stdout)["processed"] == 1

    r_cli_chaos = runner.invoke(
        cli_app,
        ["chaos-test", "--work-dir", str(tmp_path / "cli_chaos"), "--concurrency", "4"],
    )
    assert r_cli_chaos.exit_code == 0
    assert json.loads(r_cli_chaos.stdout)["all_passed"] is True
