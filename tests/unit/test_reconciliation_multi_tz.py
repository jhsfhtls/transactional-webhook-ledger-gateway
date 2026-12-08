"""Unit tests for multi-timezone D+1 settlement reconciliation."""

from __future__ import annotations

import csv
import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from scripts.generate_synthetic_settlement import (
    build_synthetic_settlement_records,
    write_synthetic_settlements,
)

from twl_gateway.ledger import (
    DecimalAmount,
    DoubleEntryLedger,
    FloatNotAllowedError,
    LedgerLine,
)
from twl_gateway.reconciliation import (
    SettlementReconciler,
    SettlementRecord,
)
from twl_gateway.storage import SqliteWalAdapter


def _post_sale(
    ledger: DoubleEntryLedger,
    *,
    event_id: str,
    gross: str,
    fee: str,
    occurred_at_utc: datetime,
    currency: str = "BRL",
) -> None:
    gross_amt = DecimalAmount.from_value(gross, currency)
    fee_amt = DecimalAmount.from_value(fee, currency)
    net_amt = DecimalAmount.from_subunits(gross_amt.subunits - fee_amt.subunits, currency)
    lines = [
        LedgerLine("ASSET:GATEWAY_RECEIVABLE", "DEBIT", net_amt),
        LedgerLine("EXPENSE:GATEWAY_FEE", "DEBIT", fee_amt),
        LedgerLine("REVENUE:GROSS_SALES", "CREDIT", gross_amt),
    ]
    ledger.post_transaction(
        idempotency_key=f"sale:{event_id}",
        event_id=event_id,
        lines=lines,
        occurred_at_utc=occurred_at_utc,
    )


def _stl(event_id: str, gross: str, fee: str, net: str, settled_at: str) -> SettlementRecord:
    return SettlementRecord(
        event_id=event_id,
        currency="BRL",
        gross_amount=DecimalAmount.from_value(gross),
        fee_amount=DecimalAmount.from_value(fee),
        net_amount=DecimalAmount.from_value(net),
        settled_at_utc=settled_at,
    )


def test_midnight_boundary_manaus_vs_sao_paulo_vs_utc(tmp_path: Path) -> None:
    adapter = SqliteWalAdapter(tmp_path / "tz_boundary.db")
    try:
        ledger = DoubleEntryLedger(adapter)
        # 2026-12-08 23:30 America/Manaus == 2026-12-09 00:30 SP == 2026-12-09 03:30 UTC
        boundary_utc = datetime(2026, 12, 9, 3, 30, 0, tzinfo=UTC)
        _post_sale(
            ledger,
            event_id="evt_midnight",
            gross="200.0000",
            fee="7.0000",
            occurred_at_utc=boundary_utc,
        )

        reconciler = SettlementReconciler(adapter)
        batch = [_stl("evt_midnight", "200.0000", "7.0000", "193.0000", boundary_utc.isoformat())]

        manaus_dec8 = reconciler.reconcile(
            batch, settlement_date=date(2026, 12, 8), timezone_name="America/Manaus"
        )
        assert manaus_dec8.total_ledger_records == 1
        assert manaus_dec8.matched_count == 1
        assert manaus_dec8.net_variance == "0.0000"

        sp_dec8 = reconciler.reconcile(
            batch, settlement_date=date(2026, 12, 8), timezone_name="America/Sao_Paulo"
        )
        assert sp_dec8.total_ledger_records == 0
        assert sp_dec8.counts_by_status["MISSING_IN_LEDGER"] == 1

        utc_dec8 = reconciler.reconcile(
            batch, settlement_date=date(2026, 12, 8), timezone_name="UTC"
        )
        assert utc_dec8.total_ledger_records == 0
        assert utc_dec8.counts_by_status["MISSING_IN_LEDGER"] == 1

        sp_dec9 = reconciler.reconcile(
            batch, settlement_date=date(2026, 12, 9), timezone_name="America/Sao_Paulo"
        )
        utc_dec9 = reconciler.reconcile(
            batch, settlement_date=date(2026, 12, 9), timezone_name="UTC"
        )
        assert sp_dec9.matched_count == 1
        assert utc_dec9.matched_count == 1
    finally:
        adapter.close()


def test_all_five_reconciliation_statuses_and_variance(tmp_path: Path) -> None:
    adapter = SqliteWalAdapter(tmp_path / "statuses.db")
    try:
        ledger = DoubleEntryLedger(adapter)
        ts = datetime(2026, 12, 8, 15, 0, 0, tzinfo=UTC)
        _post_sale(ledger, event_id="evt_1_match", gross="100", fee="3", occurred_at_utc=ts)
        _post_sale(ledger, event_id="evt_2_miss_stl", gross="50", fee="2", occurred_at_utc=ts)
        _post_sale(ledger, event_id="evt_3_fee_drift", gross="80", fee="2", occurred_at_utc=ts)
        _post_sale(ledger, event_id="evt_4_amt_diff", gross="60", fee="2", occurred_at_utc=ts)

        batch = [
            _stl("evt_1_match", "100.0000", "3.0000", "97.0000", ts.isoformat()),
            _stl("evt_3_fee_drift", "80.0000", "2.0050", "77.9950", ts.isoformat()),
            _stl("evt_4_amt_diff", "65.0000", "2.0000", "63.0000", ts.isoformat()),
            _stl("evt_5_miss_led", "40.0000", "1.0000", "39.0000", ts.isoformat()),
        ]
        reconciler = SettlementReconciler(adapter)
        report = reconciler.reconcile(
            batch, settlement_date=date(2026, 12, 8), timezone_name="America/Manaus"
        )

        assert report.counts_by_status == {
            "MATCHED": 1,
            "MISSING_IN_LEDGER": 1,
            "MISSING_IN_SETTLEMENT": 1,
            "FEE_DRIFT": 1,
            "AMOUNT_MISMATCH": 1,
        }
        assert report.discrepancy_count == 4
        # Ledger net: 97+48+78+58 = 281.0000; Settlement net: 97+77.9950+63+39 = 276.9950
        assert report.ledger_net_total == "281.0000"
        assert report.settlement_net_total == "276.9950"
        assert report.net_variance == "-4.0050"
        payload = report.to_dict()
        assert payload["timezone"] == "America/Manaus"
        assert isinstance(payload["items"], list)
        assert len(payload["items"]) == 5
    finally:
        adapter.close()


def test_csv_json_loaders_float_rejection_and_synthetic_generator(tmp_path: Path) -> None:
    adapter = SqliteWalAdapter(tmp_path / "loaders.db")
    try:
        ledger = DoubleEntryLedger(adapter)
        rows = build_synthetic_settlement_records(seed=42, count=4)
        assert rows == build_synthetic_settlement_records(seed=42, count=4)

        for row in rows:
            _post_sale(
                ledger,
                event_id=row["event_id"],
                gross=row["gross_amount"],
                fee=row["fee_amount"],
                occurred_at_utc=datetime.fromisoformat(row["settled_at_utc"]),
            )

        out_dir = tmp_path / "syn"
        write_synthetic_settlements(out_dir, seed=42, count=4)
        reconciler = SettlementReconciler(adapter)

        csv_rep = reconciler.reconcile_csv(
            out_dir / "synthetic_settlement.csv",
            settlement_date=date(2026, 12, 8),
            timezone_name="America/Manaus",
        )
        json_rep = reconciler.reconcile_json(
            out_dir / "synthetic_settlement.json",
            settlement_date=date(2026, 12, 8),
            timezone_name="America/Manaus",
        )
        assert csv_rep.matched_count == 4
        assert json_rep.matched_count == 4
        assert csv_rep.net_variance == "0.0000"

        bad_json = tmp_path / "bad_float.json"
        bad_json.write_text(
            json.dumps([{
                "event_id": "evt_f", "currency": "BRL", "gross_amount": 100.0,
                "fee_amount": "3.0000", "net_amount": "97.0000",
                "settled_at_utc": "2026-12-08T16:00:00+00:00",
            }]),
            encoding="utf-8",
        )
        with pytest.raises(FloatNotAllowedError):
            reconciler.reconcile_json(
                bad_json, settlement_date=date(2026, 12, 8), timezone_name="UTC"
            )

        with pytest.raises(ValueError, match="Unsupported timezone"):
            reconciler.cutoff_window_utc(date(2026, 12, 8), "Mars/Olympus")

        dup_csv = tmp_path / "dup.csv"
        with dup_csv.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(
                handle,
                fieldnames=(
                    "event_id", "currency", "gross_amount",
                    "fee_amount", "net_amount", "settled_at_utc",
                ),
            )
            writer.writeheader()
            writer.writerow(rows[0])
            writer.writerow(rows[0])
        with pytest.raises(ValueError, match="Duplicate event_id"):
            reconciler.reconcile_csv(
                dup_csv, settlement_date=date(2026, 12, 8), timezone_name="America/Manaus"
            )
    finally:
        adapter.close()
