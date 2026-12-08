"""Immutable append-only double-entry ledger with SHA-256 hash-chain."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, cast

import yaml

from twl_gateway.ledger.errors import (
    TransactionNotFoundError,
    UnbalancedJournalEntryError,
    UnknownAccountError,
)
from twl_gateway.ledger.money import DecimalAmount
from twl_gateway.storage.adapter import DatabaseAdapter

GENESIS_HASH: str = "0" * 64
Direction = Literal["DEBIT", "CREDIT"]

_LEDGER_DDL: tuple[str, ...] = (
    """CREATE TABLE IF NOT EXISTS ledger_transactions (
        seq INTEGER PRIMARY KEY AUTOINCREMENT, tx_id TEXT NOT NULL UNIQUE,
        idempotency_key TEXT NOT NULL UNIQUE, event_id TEXT NOT NULL,
        currency TEXT NOT NULL, reverses_tx_id TEXT, prev_tx_hash TEXT NOT NULL,
        tx_hash TEXT NOT NULL UNIQUE, occurred_at_utc TEXT NOT NULL,
        created_at_utc TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS ledger_entries (
        entry_id INTEGER PRIMARY KEY AUTOINCREMENT,
        tx_id TEXT NOT NULL REFERENCES ledger_transactions(tx_id),
        account_code TEXT NOT NULL,
        direction TEXT NOT NULL CHECK(direction IN ('DEBIT', 'CREDIT')),
        amount_decimal TEXT NOT NULL,
        amount_subunits INTEGER NOT NULL CHECK(amount_subunits > 0),
        currency TEXT NOT NULL)""",
    "CREATE INDEX IF NOT EXISTS idx_ledger_entries_account "
    "ON ledger_entries (account_code, currency)",
    "CREATE TRIGGER IF NOT EXISTS trg_ledger_tx_no_update BEFORE UPDATE ON ledger_transactions "
    "BEGIN SELECT RAISE(ABORT, 'ledger_transactions is append-only'); END",
    "CREATE TRIGGER IF NOT EXISTS trg_ledger_tx_no_delete BEFORE DELETE ON ledger_transactions "
    "BEGIN SELECT RAISE(ABORT, 'ledger_transactions is append-only'); END",
    "CREATE TRIGGER IF NOT EXISTS trg_ledger_entries_no_update BEFORE UPDATE ON ledger_entries "
    "BEGIN SELECT RAISE(ABORT, 'ledger_entries is append-only'); END",
    "CREATE TRIGGER IF NOT EXISTS trg_ledger_entries_no_delete BEFORE DELETE ON ledger_entries "
    "BEGIN SELECT RAISE(ABORT, 'ledger_entries is append-only'); END",
)


@dataclass(frozen=True)
class LedgerLine:
    """Single debit or credit posting line inside a journal transaction."""
    account_code: str
    direction: Direction
    amount: DecimalAmount

@dataclass(frozen=True)
class JournalTransaction:
    """Immutable posted double-entry transaction linked into the SHA-256 hash-chain."""
    tx_id: str
    idempotency_key: str
    event_id: str
    currency: str
    lines: tuple[LedgerLine, ...]
    reverses_tx_id: str | None
    prev_tx_hash: str
    tx_hash: str
    occurred_at_utc: str
    created_at_utc: str

@dataclass(frozen=True)
class ChainVerificationResult:
    """Result of auditing the full ledger SHA-256 hash-chain offline."""
    valid: bool
    transactions_checked: int
    broken_tx_id: str | None = None
    reason: str | None = None


def _utc_now() -> datetime:
    return datetime.now(tz=UTC)


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat()


def _default_chart_path() -> Path:
    return Path(__file__).resolve().parents[3] / "catalog" / "chart_of_accounts.yaml"


def _load_chart_of_accounts(chart_path: Path) -> dict[str, Direction]:
    raw = yaml.safe_load(chart_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict) or "accounts" not in raw:
        raise ValueError(f"Invalid chart of accounts YAML: {chart_path}")
    chart: dict[str, Direction] = {}
    for entry in raw["accounts"]:
        code = str(entry["code"])
        normal = str(entry["normal_balance"])
        if normal not in ("DEBIT", "CREDIT"):
            raise ValueError(f"Invalid normal_balance {normal!r} for account {code}")
        chart[code] = cast(Direction, normal)
    return chart


def _sorted_lines(lines: Sequence[LedgerLine]) -> tuple[LedgerLine, ...]:
    return tuple(sorted(lines, key=lambda ln: (ln.account_code, ln.direction, ln.amount.subunits)))


def _compute_tx_hash(
    *, tx_id: str, idempotency_key: str, event_id: str, currency: str,
    reverses_tx_id: str | None, occurred_at_utc: str,
    lines: Sequence[LedgerLine], prev_tx_hash: str,
) -> str:
    canonical = {
        "tx_id": tx_id, "idempotency_key": idempotency_key, "event_id": event_id,
        "currency": currency, "reverses_tx_id": reverses_tx_id,
        "occurred_at_utc": occurred_at_utc, "prev_tx_hash": prev_tx_hash,
        "lines": [
            {"account_code": ln.account_code, "direction": ln.direction,
             "amount_decimal": ln.amount.format_decimal(), "amount_subunits": ln.amount.subunits}
            for ln in _sorted_lines(lines)
        ],
    }
    return hashlib.sha256(
        json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _hydrate_transaction(conn: sqlite3.Connection, tx_row: sqlite3.Row) -> JournalTransaction:
    tx_id = str(tx_row["tx_id"])
    entry_rows = conn.execute(
        "SELECT account_code, direction, amount_subunits, currency FROM ledger_entries "
        "WHERE tx_id = ? ORDER BY account_code, direction, amount_subunits, entry_id",
        (tx_id,),
    ).fetchall()
    lines = tuple(
        LedgerLine(
            account_code=str(r["account_code"]),
            direction=cast(Direction, str(r["direction"])),
            amount=DecimalAmount.from_subunits(int(r["amount_subunits"]), str(r["currency"])),
        )
        for r in entry_rows
    )
    rev = tx_row["reverses_tx_id"]
    return JournalTransaction(
        tx_id=tx_id, idempotency_key=str(tx_row["idempotency_key"]),
        event_id=str(tx_row["event_id"]), currency=str(tx_row["currency"]),
        lines=lines, reverses_tx_id=str(rev) if rev is not None else None,
        prev_tx_hash=str(tx_row["prev_tx_hash"]), tx_hash=str(tx_row["tx_hash"]),
        occurred_at_utc=str(tx_row["occurred_at_utc"]),
        created_at_utc=str(tx_row["created_at_utc"]),
    )


class DoubleEntryLedger:
    """Append-only double-entry ledger enforcing DECIMAL(18,4) balance and SHA-256 chain."""

    def __init__(
        self,
        adapter: DatabaseAdapter,
        chart_path: Path | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._adapter = adapter
        self._chart = _load_chart_of_accounts(chart_path or _default_chart_path())
        self._clock: Callable[[], datetime] = clock if clock is not None else _utc_now
        self._adapter.init_schema(_LEDGER_DDL)

    @property
    def chart_of_accounts(self) -> dict[str, Direction]:
        """Return mapping of valid account codes to their normal balance direction."""
        return dict(self._chart)

    def _validate_lines(self, lines: Sequence[LedgerLine]) -> str:
        if len(lines) < 2:
            raise UnbalancedJournalEntryError("A journal transaction requires at least 2 lines")
        currencies = {ln.amount.currency for ln in lines}
        if len(currencies) != 1:
            raise UnbalancedJournalEntryError("All lines in a transaction must share one currency")
        debit_sum, credit_sum = 0, 0
        for ln in lines:
            if ln.account_code not in self._chart:
                raise UnknownAccountError(f"Unknown account code: {ln.account_code}")
            if ln.amount.subunits <= 0:
                raise UnbalancedJournalEntryError(
                    f"Amount must be strictly positive, got {ln.amount.format_decimal()}"
                )
            if ln.direction == "DEBIT":
                debit_sum += ln.amount.subunits
            elif ln.direction == "CREDIT":
                credit_sum += ln.amount.subunits
            else:
                raise ValueError(f"Unsupported direction: {ln.direction}")
        if debit_sum != credit_sum:
            raise UnbalancedJournalEntryError(
                f"Unbalanced journal entry: debits={debit_sum} != credits={credit_sum}"
            )
        return next(iter(currencies))

    def post_transaction_in_conn(
        self,
        conn: sqlite3.Connection,
        *,
        idempotency_key: str,
        event_id: str,
        lines: Sequence[LedgerLine],
        occurred_at_utc: datetime | None = None,
        reverses_tx_id: str | None = None,
    ) -> JournalTransaction:
        """Post balanced transaction inside caller's active BEGIN IMMEDIATE connection."""
        if not idempotency_key or not event_id:
            raise ValueError("idempotency_key and event_id must be non-empty")
        currency = self._validate_lines(lines)
        sorted_lines = _sorted_lines(lines)
        now_dt = self._clock()
        occurred_iso = _iso_utc(occurred_at_utc or now_dt)
        created_iso = _iso_utc(now_dt)

        existing = conn.execute(
            "SELECT * FROM ledger_transactions WHERE idempotency_key = ?",
            (idempotency_key,),
        ).fetchone()
        if existing is not None:
            return _hydrate_transaction(conn, existing)

        prev_row = conn.execute(
            "SELECT tx_hash FROM ledger_transactions ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        prev_tx_hash = str(prev_row["tx_hash"]) if prev_row is not None else GENESIS_HASH
        tx_id = f"tx_{uuid.uuid4().hex[:16]}"
        tx_hash = _compute_tx_hash(
            tx_id=tx_id, idempotency_key=idempotency_key, event_id=event_id,
            currency=currency, reverses_tx_id=reverses_tx_id,
            occurred_at_utc=occurred_iso, lines=sorted_lines, prev_tx_hash=prev_tx_hash,
        )
        conn.execute(
            "INSERT INTO ledger_transactions (tx_id, idempotency_key, event_id, currency, "
            "reverses_tx_id, prev_tx_hash, tx_hash, occurred_at_utc, created_at_utc) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (tx_id, idempotency_key, event_id, currency, reverses_tx_id,
             prev_tx_hash, tx_hash, occurred_iso, created_iso),
        )
        conn.executemany(
            "INSERT INTO ledger_entries (tx_id, account_code, direction, "
            "amount_decimal, amount_subunits, currency) VALUES (?, ?, ?, ?, ?, ?)",
            [
                (tx_id, ln.account_code, ln.direction, ln.amount.format_decimal(),
                 ln.amount.subunits, currency)
                for ln in sorted_lines
            ],
        )
        return JournalTransaction(
            tx_id, idempotency_key, event_id, currency, sorted_lines,
            reverses_tx_id, prev_tx_hash, tx_hash, occurred_iso, created_iso,
        )

    def post_transaction(
        self,
        *,
        idempotency_key: str,
        event_id: str,
        lines: Sequence[LedgerLine],
        occurred_at_utc: datetime | None = None,
        reverses_tx_id: str | None = None,
    ) -> JournalTransaction:
        """Validate double-entry balance and append an immutable transaction atomically."""
        with self._adapter.write_transaction() as conn:
            return self.post_transaction_in_conn(
                conn,
                idempotency_key=idempotency_key,
                event_id=event_id,
                lines=lines,
                occurred_at_utc=occurred_at_utc,
                reverses_tx_id=reverses_tx_id,
            )

    def post_reversal(
        self,
        original_tx_id: str,
        *,
        idempotency_key: str,
        event_id: str,
        occurred_at_utc: datetime | None = None,
    ) -> JournalTransaction:
        """Append a compensating reversal transaction flipping DEBIT <-> CREDIT."""
        with self._adapter.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM ledger_transactions WHERE tx_id = ?", (original_tx_id,)
            ).fetchone()
            if row is None:
                raise TransactionNotFoundError(f"Original transaction not found: {original_tx_id}")
            original = _hydrate_transaction(conn, row)

        reversed_lines = [
            LedgerLine(
                account_code=ln.account_code,
                direction="CREDIT" if ln.direction == "DEBIT" else "DEBIT",
                amount=ln.amount,
            )
            for ln in original.lines
        ]
        return self.post_transaction(
            idempotency_key=idempotency_key,
            event_id=event_id,
            lines=reversed_lines,
            occurred_at_utc=occurred_at_utc,
            reverses_tx_id=original_tx_id,
        )

    def account_balance(self, account_code: str, currency: str = "BRL") -> DecimalAmount:
        """Return net account balance signed according to the account's normal balance."""
        if account_code not in self._chart:
            raise UnknownAccountError(f"Unknown account code: {account_code}")
        normal = self._chart[account_code]
        with self._adapter.read_connection() as conn:
            row = conn.execute(
                "SELECT "
                "COALESCE(SUM(CASE WHEN direction='DEBIT' THEN amount_subunits ELSE 0 END), 0), "
                "COALESCE(SUM(CASE WHEN direction='CREDIT' THEN amount_subunits ELSE 0 END), 0) "
                "FROM ledger_entries WHERE account_code = ? AND currency = ?",
                (account_code, currency),
            ).fetchone()
            assert row is not None
            debits, credits = int(row[0]), int(row[1])
        net_subunits = (debits - credits) if normal == "DEBIT" else (credits - debits)
        return DecimalAmount.from_subunits(net_subunits, currency)

    def trial_balance(self, currency: str = "BRL") -> dict[str, DecimalAmount]:
        """Return signed balances for all accounts that have posted entries."""
        with self._adapter.read_connection() as conn:
            rows = conn.execute(
                "SELECT DISTINCT account_code FROM ledger_entries "
                "WHERE currency = ? ORDER BY account_code ASC",
                (currency,),
            ).fetchall()
        return {
            str(r["account_code"]): self.account_balance(str(r["account_code"]), currency)
            for r in rows
        }

    def verify_hash_chain(self) -> ChainVerificationResult:
        """Audit full hash-chain continuity and double-entry invariant across all transactions."""
        with self._adapter.read_connection() as conn:
            tx_rows = conn.execute("SELECT * FROM ledger_transactions ORDER BY seq ASC").fetchall()
            expected_prev = GENESIS_HASH
            checked = 0
            for tx_row in tx_rows:
                tx = _hydrate_transaction(conn, tx_row)
                checked += 1
                if tx.prev_tx_hash != expected_prev:
                    return ChainVerificationResult(
                        False, checked, tx.tx_id, "prev_tx_hash chain link mismatch"
                    )
                debit_sum = sum(ln.amount.subunits for ln in tx.lines if ln.direction == "DEBIT")
                credit_sum = sum(ln.amount.subunits for ln in tx.lines if ln.direction == "CREDIT")
                if debit_sum != credit_sum:
                    return ChainVerificationResult(
                        False, checked, tx.tx_id, "unbalanced debit and credit subunits"
                    )
                recomputed = _compute_tx_hash(
                    tx_id=tx.tx_id, idempotency_key=tx.idempotency_key, event_id=tx.event_id,
                    currency=tx.currency, reverses_tx_id=tx.reverses_tx_id,
                    occurred_at_utc=tx.occurred_at_utc, lines=tx.lines,
                    prev_tx_hash=tx.prev_tx_hash,
                )
                if recomputed != tx.tx_hash:
                    return ChainVerificationResult(
                        False,
                        checked,
                        tx.tx_id,
                        "tx_hash mismatch indicating payload or line tampering",
                    )
                expected_prev = tx.tx_hash
        return ChainVerificationResult(valid=True, transactions_checked=checked)
