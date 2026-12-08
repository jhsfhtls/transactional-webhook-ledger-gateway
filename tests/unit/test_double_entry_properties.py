"""Property-based and unit tests for DoubleEntryLedger invariants."""

from __future__ import annotations

import tempfile
from decimal import Decimal
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from twl_gateway.ledger import (
    DecimalAmount,
    DoubleEntryLedger,
    LedgerLine,
    UnbalancedJournalEntryError,
    UnknownAccountError,
)
from twl_gateway.storage import SqliteWalAdapter


@settings(max_examples=50, deadline=None)
@given(
    net_subunits=st.integers(min_value=1, max_value=10_000_000),
    fee_subunits=st.integers(min_value=1, max_value=500_000),
)
def test_hypothesis_double_entry_balance_hash_chain_and_reversal(
    net_subunits: int,
    fee_subunits: int,
) -> None:
    with tempfile.TemporaryDirectory() as tmp_dir:
        adapter = SqliteWalAdapter(Path(tmp_dir) / "prop_ledger.db")
        try:
            ledger = DoubleEntryLedger(adapter)
            net_amt = DecimalAmount.from_subunits(net_subunits, "BRL")
            fee_amt = DecimalAmount.from_subunits(fee_subunits, "BRL")
            gross_amt = DecimalAmount.from_subunits(net_subunits + fee_subunits, "BRL")

            tx = ledger.post_transaction(
                idempotency_key="cap:evt_prop_1",
                event_id="evt_prop_1",
                lines=[
                    LedgerLine("ASSET:GATEWAY_RECEIVABLE", "DEBIT", net_amt),
                    LedgerLine("EXPENSE:GATEWAY_FEE", "DEBIT", fee_amt),
                    LedgerLine("REVENUE:GROSS_SALES", "CREDIT", gross_amt),
                ],
            )
            debits = sum(ln.amount.subunits for ln in tx.lines if ln.direction == "DEBIT")
            credits = sum(ln.amount.subunits for ln in tx.lines if ln.direction == "CREDIT")
            assert debits == credits

            receivable = ledger.account_balance("ASSET:GATEWAY_RECEIVABLE").subunits
            fee = ledger.account_balance("EXPENSE:GATEWAY_FEE").subunits
            gross = ledger.account_balance("REVENUE:GROSS_SALES").subunits
            assert receivable + fee == gross

            rev = ledger.post_reversal(
                tx.tx_id, idempotency_key="rev:evt_prop_1", event_id="evt_prop_rev"
            )
            assert rev.reverses_tx_id == tx.tx_id
            for acct in ("ASSET:GATEWAY_RECEIVABLE", "EXPENSE:GATEWAY_FEE", "REVENUE:GROSS_SALES"):
                assert ledger.account_balance(acct).subunits == 0
            check = ledger.verify_hash_chain()
            assert check.valid is True
            assert check.transactions_checked == 2
        finally:
            adapter.close()


def test_ledger_rejects_unbalanced_and_unknown_accounts(tmp_path: Path) -> None:
    adapter = SqliteWalAdapter(tmp_path / "errors.db")
    try:
        ledger = DoubleEntryLedger(adapter)
        d = DecimalAmount.from_value
        with pytest.raises(UnbalancedJournalEntryError):
            ledger.post_transaction(
                idempotency_key="unbal_1",
                event_id="evt_unbal",
                lines=[
                    LedgerLine("ASSET:GATEWAY_RECEIVABLE", "DEBIT", d("100")),
                    LedgerLine("REVENUE:GROSS_SALES", "CREDIT", d("99.9999")),
                ],
            )
        with pytest.raises(UnknownAccountError):
            ledger.post_transaction(
                idempotency_key="unk_1",
                event_id="evt_unk",
                lines=[
                    LedgerLine("ASSET:NON_EXISTENT", "DEBIT", d("10")),
                    LedgerLine("REVENUE:GROSS_SALES", "CREDIT", d("10")),
                ],
            )
    finally:
        adapter.close()


def test_ledger_idempotent_post_and_bankers_rounding_to_cents(tmp_path: Path) -> None:
    assert DecimalAmount.from_value("10.0050").to_cents() == 1000
    assert DecimalAmount.from_value("10.0150").to_cents() == 1002
    assert DecimalAmount.from_value(Decimal("42.125")).format_decimal() == "42.1250"

    adapter = SqliteWalAdapter(tmp_path / "idem.db")
    try:
        ledger = DoubleEntryLedger(adapter)
        lines = [
            LedgerLine("ASSET:CASH_CLEARING", "DEBIT", DecimalAmount.from_value("50.0000")),
            LedgerLine("ASSET:GATEWAY_RECEIVABLE", "CREDIT", DecimalAmount.from_value("50.0000")),
        ]
        tx1 = ledger.post_transaction(idempotency_key="settle:1", event_id="evt_s1", lines=lines)
        tx2 = ledger.post_transaction(idempotency_key="settle:1", event_id="evt_s1", lines=lines)

        assert tx1.tx_id == tx2.tx_id
        assert tx1.tx_hash == tx2.tx_hash
        assert ledger.trial_balance()["ASSET:CASH_CLEARING"].format_decimal() == "50.0000"
    finally:
        adapter.close()
