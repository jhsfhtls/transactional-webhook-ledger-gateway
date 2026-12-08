"""Adversarial tests for float rejection, SQLite append-only triggers, and hash-chain."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from twl_gateway.ledger import (
    DecimalAmount,
    DoubleEntryLedger,
    FloatNotAllowedError,
    InvalidMoneyError,
    LedgerLine,
)
from twl_gateway.storage import SqliteWalAdapter


def test_float_and_bool_rejected_in_money_domain() -> None:
    with pytest.raises(FloatNotAllowedError):
        DecimalAmount.from_value(19.99)  # type: ignore[arg-type]

    with pytest.raises(FloatNotAllowedError):
        DecimalAmount.from_value(True)

    with pytest.raises(FloatNotAllowedError):
        DecimalAmount.from_subunits(10.0)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "bad_raw",
    [
        "",
        "not_a_number",
        "NaN",
        "Infinity",
        "100000000000000.0000",
        "1" * 35,
    ],
)
def test_invalid_or_overflow_decimal_rejected(bad_raw: str) -> None:
    with pytest.raises(InvalidMoneyError):
        DecimalAmount.from_value(bad_raw)


def test_sqlite_triggers_block_update_and_delete(tmp_path: Path) -> None:
    db_path = tmp_path / "append_only.db"
    adapter = SqliteWalAdapter(db_path)
    try:
        ledger = DoubleEntryLedger(adapter)
        tx = ledger.post_transaction(
            idempotency_key="tx_imm_1",
            event_id="evt_imm_1",
            lines=[
                LedgerLine(
                    "ASSET:GATEWAY_RECEIVABLE", "DEBIT", DecimalAmount.from_value("25.0000")
                ),
                LedgerLine("REVENUE:GROSS_SALES", "CREDIT", DecimalAmount.from_value("25.0000")),
            ],
        )

        raw_conn = sqlite3.connect(str(db_path))
        try:
            with pytest.raises(sqlite3.DatabaseError, match="append-only"):
                raw_conn.execute(
                    "UPDATE ledger_entries SET amount_subunits = 999 WHERE tx_id = ?",
                    (tx.tx_id,),
                )
            with pytest.raises(sqlite3.DatabaseError, match="append-only"):
                raw_conn.execute(
                    "DELETE FROM ledger_transactions WHERE tx_id = ?",
                    (tx.tx_id,),
                )
        finally:
            raw_conn.close()
    finally:
        adapter.close()


def test_verify_hash_chain_detects_rogue_dba_mutation(tmp_path: Path) -> None:
    db_path = tmp_path / "tampered_chain.db"
    adapter = SqliteWalAdapter(db_path)
    try:
        ledger = DoubleEntryLedger(adapter)
        tx = ledger.post_transaction(
            idempotency_key="tx_chain_1",
            event_id="evt_chain_1",
            lines=[
                LedgerLine(
                    "ASSET:GATEWAY_RECEIVABLE", "DEBIT", DecimalAmount.from_value("80.0000")
                ),
                LedgerLine("REVENUE:GROSS_SALES", "CREDIT", DecimalAmount.from_value("80.0000")),
            ],
        )
        assert ledger.verify_hash_chain().valid is True

        raw_conn = sqlite3.connect(str(db_path))
        try:
            raw_conn.execute("DROP TRIGGER trg_ledger_entries_no_update")
            raw_conn.execute(
                "UPDATE ledger_entries SET amount_subunits = amount_subunits + 1 "
                "WHERE tx_id = ? AND direction = 'DEBIT'",
                (tx.tx_id,),
            )
            raw_conn.commit()
        finally:
            raw_conn.close()

        result = ledger.verify_hash_chain()
        assert result.valid is False
        assert result.broken_tx_id == tx.tx_id
    finally:
        adapter.close()
