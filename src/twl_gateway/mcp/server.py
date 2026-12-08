"""Read-only stdio MCP server (twl-mcp) encapsulating outputs in <untrusted_data>."""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Mapping
from pathlib import Path

from twl_gateway import __version__
from twl_gateway.ledger import FloatNotAllowedError
from twl_gateway.sdk import WebhookLedgerGateway

_ALLOWED_ARGS: dict[str, frozenset[str]] = {
    "twl_ledger_balance": frozenset({"account_code", "currency"}),
    "twl_ledger_verify": frozenset(),
    "twl_dlq_list": frozenset({"status"}),
    "twl_reconcile_summary": frozenset(
        {"file_path", "settlement_date", "timezone_name", "currency"}
    ),
}

MCP_TOOLS: tuple[dict[str, object], ...] = (
    {
        "name": "twl_ledger_balance",
        "description": "Read-only query of account balance or full DECIMAL(18,4) trial balance.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "account_code": {"type": "string"},
                "currency": {"type": "string", "default": "BRL"},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "twl_ledger_verify",
        "description": "Read-only offline audit of the immutable SHA-256 ledger hash-chain.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    },
    {
        "name": "twl_dlq_list",
        "description": "Read-only listing of Dead-Letter Queue entries.",
        "inputSchema": {
            "type": "object",
            "properties": {"status": {"type": "string"}},
            "additionalProperties": False,
        },
    },
    {
        "name": "twl_reconcile_summary",
        "description": "Read-only D+1 multi-timezone reconciliation against CSV/JSON settlement.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "file_path": {"type": "string"},
                "settlement_date": {"type": "string"},
                "timezone_name": {"type": "string", "default": "America/Manaus"},
                "currency": {"type": "string", "default": "BRL"},
            },
            "required": ["file_path", "settlement_date"],
            "additionalProperties": False,
        },
    },
)


def wrap_untrusted_data(text: str) -> str:
    """Wrap untrusted external payload text in <untrusted_data> escaping closing tags."""
    sanitized = re.sub(r"</untrusted_data>", "&lt;/untrusted_data&gt;", text, flags=re.IGNORECASE)
    return f"<untrusted_data>\n{sanitized}\n</untrusted_data>"


def _has_nested_float(obj: object) -> bool:
    if isinstance(obj, float):
        return True
    if isinstance(obj, dict):
        return any(_has_nested_float(v) for v in obj.values())
    if isinstance(obj, (list, tuple)):
        return any(_has_nested_float(v) for v in obj)
    return False


def _err(req_id: object, code: int, message: str) -> dict[str, object]:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


def handle_jsonrpc_request(
    gateway: WebhookLedgerGateway, req: Mapping[str, object]
) -> dict[str, object]:
    """Handle one MCP JSON-RPC 2.0 request strictly in read-only mode."""
    req_id = req.get("id")
    method = req.get("method")
    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "twl-mcp", "version": __version__},
            },
        }
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": list(MCP_TOOLS)}}
    if method != "tools/call":
        return _err(req_id, -32601, f"Unsupported method: {method}")

    params = req.get("params")
    if not isinstance(params, dict):
        return _err(req_id, -32602, "params must be an object")
    tool_name = params.get("name")
    if not isinstance(tool_name, str) or tool_name not in _ALLOWED_ARGS:
        return _err(req_id, -32602, f"Unknown or disallowed tool: {tool_name}")

    arguments = params.get("arguments", {})
    if not isinstance(arguments, dict):
        return _err(req_id, -32602, "arguments must be an object")
    if _has_nested_float(arguments):
        return _err(req_id, -32602, "Binary float values are forbidden in MCP arguments")
    extra_keys = set(arguments.keys()) - _ALLOWED_ARGS[tool_name]
    if extra_keys:
        return _err(req_id, -32602, f"Unexpected argument keys: {sorted(extra_keys)}")

    try:
        if tool_name == "twl_ledger_balance":
            acct = arguments.get("account_code")
            curr = str(arguments.get("currency", "BRL"))
            data = gateway.ledger_balance(
                account_code=str(acct) if acct is not None else None, currency=curr
            )
        elif tool_name == "twl_ledger_verify":
            data = gateway.ledger_verify()
        elif tool_name == "twl_dlq_list":
            st = arguments.get("status")
            data = gateway.dlq_list(status=str(st) if st is not None else None)
        else:
            file_path = arguments.get("file_path")
            settlement_date = arguments.get("settlement_date")
            if not isinstance(file_path, str) or not isinstance(settlement_date, str):
                return _err(req_id, -32602, "file_path and settlement_date strings are required")
            data = gateway.reconcile(
                Path(file_path),
                settlement_date=settlement_date,
                timezone_name=str(arguments.get("timezone_name", "America/Manaus")),
                currency=str(arguments.get("currency", "BRL")),
            )
    except (FloatNotAllowedError, ValueError) as exc:
        return _err(req_id, -32602, str(exc))

    wrapped = wrap_untrusted_data(json.dumps(data, sort_keys=True))
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {"content": [{"type": "text", "text": wrapped}]},
    }


def main() -> None:
    """Run read-only MCP stdio loop."""
    parser = argparse.ArgumentParser(description="twl-mcp read-only stdio server.")
    parser.add_argument("--db-path", type=Path, default=None)
    args = parser.parse_args()
    with WebhookLedgerGateway(args.db_path) as gw:
        for line in sys.stdin:
            stripped = line.strip()
            if not stripped:
                continue
            try:
                req = json.loads(stripped)
            except json.JSONDecodeError:
                sys.stdout.write(json.dumps(_err(None, -32700, "Parse error")) + "\n")
                sys.stdout.flush()
                continue
            if not isinstance(req, dict):
                sys.stdout.write(json.dumps(_err(None, -32600, "Invalid Request")) + "\n")
                sys.stdout.flush()
                continue
            resp = handle_jsonrpc_request(gw, req)
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()
