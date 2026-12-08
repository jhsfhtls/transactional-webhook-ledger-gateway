"""Adversarial 100x concurrency stress and C.O.R.E. evals export tests."""

from __future__ import annotations

import json
from pathlib import Path

from twl_gateway.chaos import ChaosHarness


def test_chaos_harness_100x_zero_double_spend_and_eval_export(tmp_path: Path) -> None:
    report = ChaosHarness(tmp_path / "chaos", concurrency=100, seed=42).run()

    assert report.all_passed is True
    assert report.concurrency == 100
    assert report.double_spend_count == 0
    assert report.unbalanced_transactions == 0
    assert report.unhandled_deadlocks == 0
    assert report.reconciliation_discrepancies == 0
    assert report.hash_chain_valid is True
    assert len(report.cases) == 3

    out_path = report.write_eval_report(tmp_path / "eval_report.json")
    exported = json.loads(out_path.read_text(encoding="utf-8"))

    assert exported["mode"] == "deterministic"
    assert exported["total_cases"] == 3
    assert exported["passed_cases"] == 3
    assert exported["adherence_rate"] == 1.0
    for case in exported["cases"]:
        assert set(case.keys()) == {"id", "name", "rule_target", "score", "status", "diagnostic"}
        assert case["score"] == 1.0
        assert case["status"] == "PASS"
