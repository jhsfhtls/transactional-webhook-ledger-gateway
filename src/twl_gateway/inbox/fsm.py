"""Out-of-order resilient payment state machine with optimistic version locking."""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import yaml

from twl_gateway.inbox.errors import OptimisticLockConflictError
from twl_gateway.storage.adapter import DatabaseAdapter

FsmDecision = Literal["APPLY", "DEFER", "NOOP", "REJECT"]

_PAYMENTS_DDL: tuple[str, ...] = (
    """CREATE TABLE IF NOT EXISTS payments (
        payment_id TEXT PRIMARY KEY,
        state TEXT NOT NULL,
        version INTEGER NOT NULL DEFAULT 0,
        currency TEXT NOT NULL,
        gross_subunits INTEGER NOT NULL DEFAULT 0,
        fee_subunits INTEGER NOT NULL DEFAULT 0,
        refunded_subunits INTEGER NOT NULL DEFAULT 0,
        updated_at_utc TEXT NOT NULL
    )""",
)


@dataclass(frozen=True)
class TransitionRule:
    """Single transition specification loaded from catalog/payment_state_machine.yaml."""

    from_states: frozenset[str]
    to_state: str
    defer_if_state_not_ready: bool


@dataclass(frozen=True)
class PaymentRecord:
    """Current payment aggregate projection guarded by monotonic optimistic version."""

    payment_id: str
    state: str
    version: int
    currency: str
    gross_subunits: int
    fee_subunits: int
    refunded_subunits: int
    updated_at_utc: str


def _default_fsm_path() -> Path:
    return Path(__file__).resolve().parents[3] / "catalog" / "payment_state_machine.yaml"


class PaymentStateMachine:
    """Evaluates out-of-order webhook transitions and enforces optimistic version updates."""

    def __init__(self, adapter: DatabaseAdapter, fsm_path: Path | None = None) -> None:
        self._adapter = adapter
        raw = yaml.safe_load((fsm_path or _default_fsm_path()).read_text(encoding="utf-8"))
        self.initial_state: str = str(raw["initial_state"])
        self.max_defer_attempts: int = int(raw["max_defer_attempts"])
        self.states: frozenset[str] = frozenset(str(s) for s in raw["states"])
        self._transitions: dict[str, TransitionRule] = {}
        for evt, spec in raw["transitions"].items():
            self._transitions[str(evt)] = TransitionRule(
                from_states=frozenset(str(s) for s in spec["from"]),
                to_state=str(spec["to"]),
                defer_if_state_not_ready=bool(spec["defer_if_state_not_ready"]),
            )
        self._adapter.init_schema(_PAYMENTS_DDL)

    def evaluate(self, current_state: str, event_type: str) -> tuple[FsmDecision, str]:
        """Return (decision, target_state) handling late/out-of-order events deterministically."""
        rule = self._transitions.get(event_type)
        if rule is None:
            return ("REJECT", current_state)

        if current_state in rule.from_states:
            return ("APPLY", rule.to_state)

        # Late authorization after capture/refund/dispute/settle is a safe idempotent no-op.
        if event_type == "payment.authorized" and current_state in (self.states - {"CREATED"}):
            return ("NOOP", current_state)

        # Partial refund arriving after dispute still posts financially while staying DISPUTED.
        if event_type == "payment.partial_refunded" and current_state == "DISPUTED":
            return ("APPLY", "DISPUTED")

        # Duplicate terminal/post-state event without matching from_state.
        if current_state == rule.to_state and event_type in {
            "payment.captured", "refund.succeeded", "charge.disputed", "payment.settled"
        }:
            return ("NOOP", current_state)

        if rule.defer_if_state_not_ready and current_state in {"CREATED", "AUTHORIZED"}:
            return ("DEFER", current_state)

        return ("REJECT", current_state)

    def get_or_create_in_conn(
        self, conn: sqlite3.Connection, payment_id: str, currency: str, now_iso: str
    ) -> PaymentRecord:
        """Load payment row or initialize it in initial_state inside an active transaction."""
        row = conn.execute(
            "SELECT * FROM payments WHERE payment_id = ?", (payment_id,)
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO payments (payment_id, state, version, currency, "
                "gross_subunits, fee_subunits, refunded_subunits, updated_at_utc) "
                "VALUES (?, ?, 0, ?, 0, 0, 0, ?)",
                (payment_id, self.initial_state, currency, now_iso),
            )
            return PaymentRecord(payment_id, self.initial_state, 0, currency, 0, 0, 0, now_iso)
        return _row_to_payment(row)

    def update_optimistic_in_conn(
        self,
        conn: sqlite3.Connection,
        *,
        payment_id: str,
        expected_version: int,
        new_state: str,
        gross_delta: int,
        fee_delta: int,
        refund_delta: int,
        now_iso: str,
    ) -> int:
        """Advance payment state and counters guarded by optimistic version check."""
        cur = conn.execute(
            "UPDATE payments SET state = ?, version = version + 1, "
            "gross_subunits = gross_subunits + ?, fee_subunits = fee_subunits + ?, "
            "refunded_subunits = refunded_subunits + ?, updated_at_utc = ? "
            "WHERE payment_id = ? AND version = ?",
            (
                new_state, gross_delta, fee_delta, refund_delta,
                now_iso, payment_id, expected_version,
            ),
        )
        if cur.rowcount == 0:
            raise OptimisticLockConflictError(
                f"Optimistic lock conflict for payment {payment_id} at version {expected_version}"
            )
        return expected_version + 1

    def get_payment(self, payment_id: str) -> PaymentRecord | None:
        """Fetch current payment projection by payment_id."""
        with self._adapter.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM payments WHERE payment_id = ?", (payment_id,)
            ).fetchone()
            return _row_to_payment(row) if row is not None else None


def _row_to_payment(row: sqlite3.Row) -> PaymentRecord:
    return PaymentRecord(
        payment_id=str(row["payment_id"]),
        state=str(row["state"]),
        version=int(row["version"]),
        currency=str(row["currency"]),
        gross_subunits=int(row["gross_subunits"]),
        fee_subunits=int(row["fee_subunits"]),
        refunded_subunits=int(row["refunded_subunits"]),
        updated_at_utc=str(row["updated_at_utc"]),
    )
