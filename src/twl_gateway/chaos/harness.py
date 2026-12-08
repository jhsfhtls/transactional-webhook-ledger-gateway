"""Chaos & 100x concurrency stress harness with C.O.R.E. evals JSON exporter."""

from __future__ import annotations

import json
import random
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from twl_gateway.inbox import (
    AggregateLeaseLock,
    DeadLetterQueue,
    InboxProcessor,
    PaymentStateMachine,
    WebhookInbox,
)
from twl_gateway.ledger import DecimalAmount, DoubleEntryLedger, TransactionalOutbox
from twl_gateway.reconciliation import SettlementReconciler, SettlementRecord
from twl_gateway.security import AntiReplayWindow, RawBytesHmacVerifier, sign_raw_payload
from twl_gateway.shield import ClientPathShield
from twl_gateway.storage import SqliteWalAdapter

_EPOCH = 1_796_700_000
_SECRET = "whsec_test_chaos_01"


@dataclass(frozen=True)
class ChaosCaseResult:
    """Outcome of a single chaos engineering scenario."""

    id: str
    name: str
    rule_target: str
    passed: bool
    diagnostic: str
    metrics: dict[str, object]


@dataclass(frozen=True)
class ChaosReport:
    """Aggregate chaos suite report compatible with core/scripts/evals/engine.py."""

    concurrency: int
    double_spend_count: int
    unbalanced_transactions: int
    unhandled_deadlocks: int
    reconciliation_discrepancies: int
    hash_chain_valid: bool
    all_passed: bool
    cases: tuple[ChaosCaseResult, ...]

    def to_core_eval_report(self) -> dict[str, object]:
        """Export report in the exact schema produced by core/scripts/evals/engine.py."""
        passed = sum(1 for c in self.cases if c.passed)
        total = len(self.cases)
        return {
            "mode": "deterministic",
            "model": "twl_chaos_concurrency_harness",
            "total_cases": total,
            "passed_cases": passed,
            "adherence_rate": passed / total if total else 0.0,
            "cases": [
                {
                    "id": c.id,
                    "name": c.name,
                    "rule_target": c.rule_target,
                    "score": 1.0 if c.passed else 0.0,
                    "status": "PASS" if c.passed else "FAIL",
                    "diagnostic": c.diagnostic,
                }
                for c in self.cases
            ],
        }

    def write_eval_report(self, path: Path) -> Path:
        """Write C.O.R.E. eval JSON report to a shield-validated destination."""
        safe_path = ClientPathShield.validate_output_path(path)
        safe_path.parent.mkdir(parents=True, exist_ok=True)
        safe_path.write_text(
            json.dumps(self.to_core_eval_report(), indent=2) + "\n", encoding="utf-8"
        )
        return safe_path


class ChaosHarness:
    """Runs deterministic concurrency, out-of-order storm, and fault-injection scenarios."""

    def __init__(self, work_dir: Path, *, concurrency: int = 100, seed: int = 42) -> None:
        if concurrency < 2:
            raise ValueError("concurrency must be at least 2")
        self._work_dir = ClientPathShield.validate_output_path(work_dir)
        self._work_dir.mkdir(parents=True, exist_ok=True)
        self._concurrency = concurrency
        self._seed = seed

    def _build_stack(
        self, db_name: str, clock_ref: list[datetime]
    ) -> tuple[
        SqliteWalAdapter,
        RawBytesHmacVerifier,
        WebhookInbox,
        PaymentStateMachine,
        DoubleEntryLedger,
        TransactionalOutbox,
        DeadLetterQueue,
        InboxProcessor,
    ]:
        adapter = SqliteWalAdapter(self._work_dir / db_name)
        verifier = RawBytesHmacVerifier(
            secrets_by_provider={"stripe": [_SECRET]},
            anti_replay=AntiReplayWindow(tolerance_seconds=300, clock=lambda: float(_EPOCH)),
        )
        inbox = WebhookInbox(adapter, clock=lambda: clock_ref[0])
        leases = AggregateLeaseLock(adapter, clock=lambda: clock_ref[0])
        fsm = PaymentStateMachine(adapter)
        ledger = DoubleEntryLedger(adapter, clock=lambda: clock_ref[0])
        outbox = TransactionalOutbox(adapter, clock=lambda: clock_ref[0])
        dlq = DeadLetterQueue(adapter, clock=lambda: clock_ref[0])
        proc = InboxProcessor(
            adapter, inbox, leases, fsm, ledger, outbox, dlq,
            defer_backoff_seconds=1.0, clock=lambda: clock_ref[0],
        )
        return adapter, verifier, inbox, fsm, ledger, outbox, dlq, proc

    def _run_burst_case(self) -> tuple[ChaosCaseResult, int, int, int, bool]:
        clock_ref = [datetime(2026, 12, 8, 18, 0, 0, tzinfo=UTC)]
        adapter, verifier, inbox, _, ledger, _, _, proc = self._build_stack(
            "chaos_burst.db", clock_ref
        )
        try:
            raw = json.dumps(
                {"currency": "BRL", "gross_amount": "100.0000", "fee_amount": "3.5000"},
                separators=(",", ":"),
            ).encode()
            hdrs = sign_raw_payload("stripe", _SECRET, raw, _EPOCH)
            barrier = threading.Barrier(self._concurrency, timeout=15)

            def worker(idx: int) -> str:
                barrier.wait()
                verified = verifier.verify("stripe", raw, hdrs)
                res = inbox.ingest(
                    verified, provider_event_id="evt_burst_001", aggregate_id="pay_burst_001",
                    event_type="payment.captured", headers=hdrs,
                )
                proc.process_inbox_id(res.inbox_id, worker_id=f"w-{idx}")
                return res.status

            errors = 0
            accepted = 0
            duplicates = 0
            with ThreadPoolExecutor(max_workers=self._concurrency) as pool:
                futures = [pool.submit(worker, i) for i in range(self._concurrency)]
                for fut in futures:
                    try:
                        status = fut.result()
                        if status == "ACCEPTED":
                            accepted += 1
                        elif status == "DUPLICATE_IDEMPOTENT":
                            duplicates += 1
                    except Exception:
                        errors += 1

            with adapter.read_connection() as conn:
                tx_row = conn.execute(
                    "SELECT COUNT(*) FROM ledger_transactions WHERE event_id = 'evt_burst_001'"
                ).fetchone()
                tx_count = int(tx_row[0]) if tx_row is not None else 0

            double_spends = max(0, tx_count - 1)
            chain = ledger.verify_hash_chain()
            recv = ledger.account_balance("ASSET:GATEWAY_RECEIVABLE").format_decimal()
            fee = ledger.account_balance("EXPENSE:GATEWAY_FEE").format_decimal()
            gross = ledger.account_balance("REVENUE:GROSS_SALES").format_decimal()
            passed = (
                errors == 0
                and accepted == 1
                and duplicates == self._concurrency - 1
                and tx_count == 1
                and recv == "96.5000"
                and fee == "3.5000"
                and gross == "100.0000"
                and chain.valid
            )
            diag = (
                f"accepted={accepted}, duplicates={duplicates}, "
                f"tx_count={tx_count}, errors={errors}"
            )
            case = ChaosCaseResult(
                id="TWL-CHAOS-001",
                name="100x Concurrent Duplicate Burst Zero Double-Spend",
                rule_target="zero_trust_validation",
                passed=passed,
                diagnostic=diag,
                metrics={"accepted": accepted, "duplicates": duplicates, "tx_count": tx_count},
            )
            return case, double_spends, errors, 0 if chain.valid else 1, chain.valid
        finally:
            adapter.close()

    def _run_storm_case(self) -> tuple[ChaosCaseResult, int, int, bool]:
        clock_ref = [datetime(2026, 12, 8, 18, 0, 0, tzinfo=UTC)]
        adapter, verifier, inbox, _, ledger, _, dlq, proc = self._build_stack(
            "chaos_storm.db", clock_ref
        )
        try:
            rng = random.Random(self._seed)
            n_payments = 10
            occ_iso = "2026-12-08T18:00:00+00:00"
            payloads: dict[str, dict[str, object]] = {
                "payment.authorized": {"currency": "BRL"},
                "payment.captured": {
                    "currency": "BRL", "gross_amount": "100.0000",
                    "fee_amount": "3.5000", "occurred_at_utc": occ_iso,
                },
                "payment.partial_refunded": {"currency": "BRL", "refund_amount": "10.0000"},
                "charge.disputed": {"currency": "BRL", "dispute_amount": "5.0000"},
            }
            tasks: list[tuple[str, str, str, bytes, dict[str, str]]] = []
            for p_idx in range(n_payments):
                pay_id = f"pay_storm_{p_idx:02d}"
                for evt_type, p_data in payloads.items():
                    evt_id = f"evt_storm_{p_idx:02d}_{evt_type}"
                    raw = json.dumps(p_data, separators=(",", ":")).encode()
                    hdrs = sign_raw_payload("stripe", _SECRET, raw, _EPOCH)
                    tasks.extend([(evt_id, pay_id, evt_type, raw, hdrs)] * 2)
            rng.shuffle(tasks)

            errors = 0

            def run_item(idx: int, item: tuple[str, str, str, bytes, dict[str, str]]) -> None:
                evt_id, pay_id, evt_type, raw, hdrs = item
                verified = verifier.verify("stripe", raw, hdrs)
                res = inbox.ingest(
                    verified, provider_event_id=evt_id, aggregate_id=pay_id,
                    event_type=evt_type, headers=hdrs,
                )
                proc.process_inbox_id(res.inbox_id, worker_id=f"storm-{idx % 16}")

            with ThreadPoolExecutor(max_workers=16) as pool:
                futures = [pool.submit(run_item, i, item) for i, item in enumerate(tasks)]
                for fut in futures:
                    try:
                        fut.result()
                    except Exception:
                        errors += 1

            for _ in range(5):
                proc.process_due()
                clock_ref[0] = clock_ref[0] + timedelta(seconds=2)

            stl_records = [
                SettlementRecord(
                    event_id=f"evt_storm_{p_idx:02d}_payment.captured",
                    currency="BRL",
                    gross_amount=DecimalAmount.from_value("100.0000"),
                    fee_amount=DecimalAmount.from_value("3.5000"),
                    net_amount=DecimalAmount.from_value("96.5000"),
                    settled_at_utc=occ_iso,
                )
                for p_idx in range(n_payments)
            ]
            report = SettlementReconciler(adapter).reconcile(
                stl_records, settlement_date=date(2026, 12, 8), timezone_name="America/Manaus"
            )
            chain = ledger.verify_hash_chain()
            open_dlq = len(dlq.list_entries("OPEN"))
            passed = (
                errors == 0
                and report.matched_count == n_payments
                and report.discrepancy_count == 0
                and report.net_variance == "0.0000"
                and open_dlq == 0
                and chain.valid
            )
            diag = (
                f"matched={report.matched_count}/{n_payments}, "
                f"discrepancies={report.discrepancy_count}, open_dlq={open_dlq}, errors={errors}"
            )
            case = ChaosCaseResult(
                id="TWL-CHAOS-002",
                name="Concurrent Out-of-Order Storm and D+1 Reconciliation",
                rule_target="error_handling_resilience",
                passed=passed,
                diagnostic=diag,
                metrics={
                    "matched": report.matched_count,
                    "discrepancies": report.discrepancy_count,
                },
            )
            return case, errors, report.discrepancy_count, chain.valid
        finally:
            adapter.close()

    def _run_fault_case(self) -> tuple[ChaosCaseResult, bool]:
        clock_ref = [datetime(2026, 12, 8, 18, 0, 0, tzinfo=UTC)]
        adapter, verifier, inbox, fsm, ledger, outbox, _, proc = self._build_stack(
            "chaos_fault.db", clock_ref
        )
        try:
            raw = json.dumps(
                {"currency": "BRL", "gross_amount": "75.0000", "fee_amount": "2.5000"},
                separators=(",", ":"),
            ).encode()
            hdrs = sign_raw_payload("stripe", _SECRET, raw, _EPOCH)
            verified = verifier.verify("stripe", raw, hdrs)
            res = inbox.ingest(
                verified, provider_event_id="evt_fault_001", aggregate_id="pay_fault_001",
                event_type="payment.captured", headers=hdrs,
            )

            original_enqueue = outbox.enqueue_in_conn

            def failing_enqueue(*args: object, **kwargs: object) -> int:
                raise OSError("simulated_mid_tx_io_fault")

            outbox.enqueue_in_conn = failing_enqueue  # type: ignore[method-assign]
            fault_raised = False
            try:
                proc.process_inbox_id(res.inbox_id)
            except OSError:
                fault_raised = True
            finally:
                outbox.enqueue_in_conn = original_enqueue  # type: ignore[method-assign]

            rolled_back = (
                fault_raised
                and fsm.get_payment("pay_fault_001") is None
                and len(outbox.list_messages()) == 0
                and ledger.verify_hash_chain().transactions_checked == 0
            )
            stored = inbox.get_event("stripe", "evt_fault_001")
            still_pending = stored is not None and stored["status"] == "PENDING"

            retry_res = proc.process_inbox_id(res.inbox_id)
            chain = ledger.verify_hash_chain()
            passed = (
                rolled_back
                and still_pending
                and retry_res.outcome == "PROCESSED"
                and len(outbox.list_messages()) == 1
                and chain.valid
                and chain.transactions_checked == 1
            )
            case = ChaosCaseResult(
                id="TWL-CHAOS-003",
                name="Mid-Transaction I/O Fault Atomic Rollback and Recovery",
                rule_target="error_handling_resilience",
                passed=passed,
                diagnostic=f"rolled_back={rolled_back}, retry_outcome={retry_res.outcome}",
                metrics={"rolled_back": rolled_back, "retry_outcome": retry_res.outcome},
            )
            return case, chain.valid
        finally:
            adapter.close()

    def run(self) -> ChaosReport:
        """Execute all chaos concurrency and fault-injection scenarios."""
        c1, double_spends, err1, unbal1, chain1 = self._run_burst_case()
        c2, err2, recon_disc, chain2 = self._run_storm_case()
        c3, chain3 = self._run_fault_case()
        cases = (c1, c2, c3)
        return ChaosReport(
            concurrency=self._concurrency,
            double_spend_count=double_spends,
            unbalanced_transactions=unbal1,
            unhandled_deadlocks=err1 + err2,
            reconciliation_discrepancies=recon_disc,
            hash_chain_valid=chain1 and chain2 and chain3,
            all_passed=all(c.passed for c in cases),
            cases=cases,
        )
