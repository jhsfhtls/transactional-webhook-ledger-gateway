"""Multi-timezone D+1 settlement reconciliation against the immutable ledger."""

from __future__ import annotations

import csv
import json
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

from twl_gateway.ledger.money import DecimalAmount, FloatNotAllowedError, InvalidMoneyError
from twl_gateway.storage.adapter import DatabaseAdapter

SupportedTimezone = Literal["America/Manaus", "America/Sao_Paulo", "UTC"]
SUPPORTED_TIMEZONES: frozenset[str] = frozenset({"America/Manaus", "America/Sao_Paulo", "UTC"})

ReconciliationStatus = Literal[
    "MATCHED",
    "MISSING_IN_LEDGER",
    "MISSING_IN_SETTLEMENT",
    "FEE_DRIFT",
    "AMOUNT_MISMATCH",
]

_ALL_STATUSES: tuple[ReconciliationStatus, ...] = (
    "MATCHED",
    "MISSING_IN_LEDGER",
    "MISSING_IN_SETTLEMENT",
    "FEE_DRIFT",
    "AMOUNT_MISMATCH",
)


@dataclass(frozen=True)
class SettlementRecord:
    """Single settlement extract row from a payment provider."""

    event_id: str
    currency: str
    gross_amount: DecimalAmount
    fee_amount: DecimalAmount
    net_amount: DecimalAmount
    settled_at_utc: str


@dataclass(frozen=True)
class ReconciliationItem:
    """Per-event comparison result between ledger and provider settlement."""

    event_id: str
    status: ReconciliationStatus
    currency: str
    ledger_gross: str | None
    settlement_gross: str | None
    ledger_fee: str | None
    settlement_fee: str | None
    ledger_net: str | None
    settlement_net: str | None
    amount_delta: str
    fee_delta: str


@dataclass(frozen=True)
class ReconciliationReport:
    """D+1 settlement reconciliation report bound to an explicit timezone cutoff."""

    settlement_date: str
    timezone: str
    window_start_utc: str
    window_end_utc: str
    currency: str
    total_ledger_records: int
    total_settlement_records: int
    matched_count: int
    discrepancy_count: int
    counts_by_status: dict[str, int]
    ledger_net_total: str
    settlement_net_total: str
    net_variance: str
    items: tuple[ReconciliationItem, ...]

    def to_dict(self) -> dict[str, object]:
        """Serialize report into a JSON-compatible dictionary."""
        data = asdict(self)
        data["items"] = [asdict(item) for item in self.items]
        return data


def _parse_money(raw: object, currency: str) -> DecimalAmount:
    if isinstance(raw, (bool, float)):
        raise FloatNotAllowedError(
            f"Float/bool forbidden in settlement amount: {type(raw).__name__}"
        )
    if not isinstance(raw, (str, int, Decimal)):
        raise InvalidMoneyError(f"Invalid settlement monetary literal: {raw!r}")
    return DecimalAmount.from_value(raw, currency)


def _record_from_mapping(row: dict[str, object]) -> SettlementRecord:
    currency = str(row["currency"])
    return SettlementRecord(
        event_id=str(row["event_id"]),
        currency=currency,
        gross_amount=_parse_money(row["gross_amount"], currency),
        fee_amount=_parse_money(row["fee_amount"], currency),
        net_amount=_parse_money(row["net_amount"], currency),
        settled_at_utc=str(row["settled_at_utc"]),
    )


def load_settlement_csv(path: Path) -> list[SettlementRecord]:
    """Load settlement records from CSV strictly as DECIMAL(18,4) strings."""
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        return [_record_from_mapping(dict(row)) for row in reader]


def load_settlement_json(path: Path) -> list[SettlementRecord]:
    """Load settlement records from JSON array, rejecting binary floats."""
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise ValueError("Settlement JSON must be an array of objects")
    records: list[SettlementRecord] = []
    for item in raw:
        if not isinstance(item, dict):
            raise ValueError("Each settlement JSON entry must be an object")
        records.append(_record_from_mapping(item))
    return records


def _parse_utc(ts: str) -> datetime:
    dt = datetime.fromisoformat(ts)
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def _fmt(subunits: int, currency: str) -> str:
    return DecimalAmount.from_subunits(subunits, currency).format_decimal()


class SettlementReconciler:
    """Reconciles D+1 provider settlement extracts against DoubleEntryLedger."""

    def __init__(self, adapter: DatabaseAdapter) -> None:
        self._adapter = adapter

    def cutoff_window_utc(
        self, settlement_date: date, timezone_name: str
    ) -> tuple[datetime, datetime]:
        """Compute half-open [start, end) UTC interval for a local settlement date."""
        if timezone_name not in SUPPORTED_TIMEZONES:
            raise ValueError(
                f"Unsupported timezone {timezone_name!r}; "
                f"expected one of {sorted(SUPPORTED_TIMEZONES)}"
            )
        tz = ZoneInfo(timezone_name)
        start_local = datetime.combine(settlement_date, time.min, tzinfo=tz)
        end_local = datetime.combine(settlement_date + timedelta(days=1), time.min, tzinfo=tz)
        return (start_local.astimezone(UTC), end_local.astimezone(UTC))

    def _load_ledger_sales(
        self, window_start: datetime, window_end: datetime, currency: str
    ) -> dict[str, tuple[int, int, int]]:
        with self._adapter.read_connection() as conn:
            tx_rows = conn.execute(
                "SELECT tx_id, event_id, occurred_at_utc FROM ledger_transactions "
                "WHERE reverses_tx_id IS NULL AND currency = ? ORDER BY seq ASC",
                (currency,),
            ).fetchall()

            matching_txs: list[tuple[str, str]] = []
            for r in tx_rows:
                occ = _parse_utc(str(r["occurred_at_utc"]))
                if window_start <= occ < window_end:
                    matching_txs.append((str(r["tx_id"]), str(r["event_id"])))

            ledger_by_event: dict[str, tuple[int, int, int]] = {}
            for tx_id, event_id in matching_txs:
                entries = conn.execute(
                    "SELECT account_code, direction, amount_subunits FROM ledger_entries "
                    "WHERE tx_id = ?",
                    (tx_id,),
                ).fetchall()
                gross, fee, net = 0, 0, 0
                for er in entries:
                    acct, direction, amt = (
                        str(er["account_code"]),
                        str(er["direction"]),
                        int(er["amount_subunits"]),
                    )
                    if acct == "REVENUE:GROSS_SALES" and direction == "CREDIT":
                        gross += amt
                    elif acct == "EXPENSE:GATEWAY_FEE" and direction == "DEBIT":
                        fee += amt
                    elif acct == "ASSET:GATEWAY_RECEIVABLE" and direction == "DEBIT":
                        net += amt
                if gross > 0:
                    ledger_by_event[event_id] = (gross, fee, net)
        return ledger_by_event

    def reconcile(
        self,
        settlement_records: Sequence[SettlementRecord],
        *,
        settlement_date: date,
        timezone_name: str = "America/Manaus",
        currency: str = "BRL",
    ) -> ReconciliationReport:
        """Reconcile settlement records against captured ledger sales in timezone window."""
        window_start, window_end = self.cutoff_window_utc(settlement_date, timezone_name)
        ledger_by_event = self._load_ledger_sales(window_start, window_end, currency)

        settlement_by_event: dict[str, SettlementRecord] = {}
        for rec in settlement_records:
            if rec.currency != currency:
                continue
            if rec.event_id in settlement_by_event:
                raise ValueError(f"Duplicate event_id in settlement batch: {rec.event_id}")
            settlement_by_event[rec.event_id] = rec

        counts: dict[str, int] = {st: 0 for st in _ALL_STATUSES}
        items: list[ReconciliationItem] = []
        ledger_net_total, settlement_net_total = 0, 0

        for event_id in sorted(set(ledger_by_event) | set(settlement_by_event)):
            led = ledger_by_event.get(event_id)
            stl = settlement_by_event.get(event_id)
            if led is None and stl is not None:
                status: ReconciliationStatus = "MISSING_IN_LEDGER"
                s_net = stl.net_amount.subunits
                settlement_net_total += s_net
                items.append(ReconciliationItem(
                    event_id=event_id, status=status, currency=currency,
                    ledger_gross=None, settlement_gross=stl.gross_amount.format_decimal(),
                    ledger_fee=None, settlement_fee=stl.fee_amount.format_decimal(),
                    ledger_net=None, settlement_net=stl.net_amount.format_decimal(),
                    amount_delta=stl.net_amount.format_decimal(),
                    fee_delta=stl.fee_amount.format_decimal(),
                ))
            elif led is not None and stl is None:
                status = "MISSING_IN_SETTLEMENT"
                l_gross, l_fee, l_net = led
                ledger_net_total += l_net
                items.append(ReconciliationItem(
                    event_id=event_id, status=status, currency=currency,
                    ledger_gross=_fmt(l_gross, currency), settlement_gross=None,
                    ledger_fee=_fmt(l_fee, currency), settlement_fee=None,
                    ledger_net=_fmt(l_net, currency), settlement_net=None,
                    amount_delta=_fmt(-l_net, currency), fee_delta=_fmt(-l_fee, currency),
                ))
            else:
                assert led is not None and stl is not None
                l_gross, l_fee, l_net = led
                s_gross, s_fee, s_net = (
                    stl.gross_amount.subunits, stl.fee_amount.subunits, stl.net_amount.subunits
                )
                ledger_net_total += l_net
                settlement_net_total += s_net
                if (l_gross, l_fee, l_net) == (s_gross, s_fee, s_net):
                    status = "MATCHED"
                elif l_gross == s_gross:
                    status = "FEE_DRIFT"
                else:
                    status = "AMOUNT_MISMATCH"
                items.append(ReconciliationItem(
                    event_id=event_id, status=status, currency=currency,
                    ledger_gross=_fmt(l_gross, currency),
                    settlement_gross=stl.gross_amount.format_decimal(),
                    ledger_fee=_fmt(l_fee, currency),
                    settlement_fee=stl.fee_amount.format_decimal(),
                    ledger_net=_fmt(l_net, currency),
                    settlement_net=stl.net_amount.format_decimal(),
                    amount_delta=_fmt(s_net - l_net, currency),
                    fee_delta=_fmt(s_fee - l_fee, currency),
                ))
            counts[status] += 1

        matched = counts["MATCHED"]
        discrepancies = len(items) - matched
        return ReconciliationReport(
            settlement_date=settlement_date.isoformat(),
            timezone=timezone_name,
            window_start_utc=window_start.isoformat(),
            window_end_utc=window_end.isoformat(),
            currency=currency,
            total_ledger_records=len(ledger_by_event),
            total_settlement_records=len(settlement_by_event),
            matched_count=matched,
            discrepancy_count=discrepancies,
            counts_by_status=counts,
            ledger_net_total=_fmt(ledger_net_total, currency),
            settlement_net_total=_fmt(settlement_net_total, currency),
            net_variance=_fmt(settlement_net_total - ledger_net_total, currency),
            items=tuple(items),
        )

    def reconcile_csv(
        self,
        path: Path,
        *,
        settlement_date: date,
        timezone_name: str = "America/Manaus",
        currency: str = "BRL",
    ) -> ReconciliationReport:
        """Load CSV settlement file and run multi-timezone reconciliation."""
        return self.reconcile(
            load_settlement_csv(path),
            settlement_date=settlement_date,
            timezone_name=timezone_name,
            currency=currency,
        )

    def reconcile_json(
        self,
        path: Path,
        *,
        settlement_date: date,
        timezone_name: str = "America/Manaus",
        currency: str = "BRL",
    ) -> ReconciliationReport:
        """Load JSON settlement file and run multi-timezone reconciliation."""
        return self.reconcile(
            load_settlement_json(path),
            settlement_date=settlement_date,
            timezone_name=timezone_name,
            currency=currency,
        )
