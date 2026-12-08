"""Deterministic synthetic D+1 settlement extract generator (seed=42, zero-float)."""

from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

from twl_gateway.ledger.money import DecimalAmount
from twl_gateway.shield import ClientPathShield

_FIELDNAMES = ("event_id", "currency", "gross_amount", "fee_amount", "net_amount", "settled_at_utc")


def build_synthetic_settlement_records(seed: int = 42, count: int = 5) -> list[dict[str, str]]:
    """Generate deterministic synthetic settlement rows including a Manaus midnight boundary."""
    rng = random.Random(seed)
    base_utc = datetime(2026, 12, 8, 16, 0, 0, tzinfo=UTC)
    records: list[dict[str, str]] = []

    for idx in range(max(1, count - 1)):
        gross_subunits = rng.randint(50, 500) * 10_000
        fee_subunits = (gross_subunits * 35) // 1000
        net_subunits = gross_subunits - fee_subunits
        ts = (base_utc + timedelta(minutes=idx * 45)).isoformat()
        records.append({
            "event_id": f"evt_syn_{idx + 1:03d}",
            "currency": "BRL",
            "gross_amount": DecimalAmount.from_subunits(gross_subunits, "BRL").format_decimal(),
            "fee_amount": DecimalAmount.from_subunits(fee_subunits, "BRL").format_decimal(),
            "net_amount": DecimalAmount.from_subunits(net_subunits, "BRL").format_decimal(),
            "settled_at_utc": ts,
        })

    # Midnight boundary: 2026-12-08T23:30:00-04:00 (Manaus) == 2026-12-09T03:30:00+00:00 (UTC)
    records.append({
        "event_id": "evt_syn_boundary",
        "currency": "BRL",
        "gross_amount": "200.0000",
        "fee_amount": "7.0000",
        "net_amount": "193.0000",
        "settled_at_utc": "2026-12-09T03:30:00+00:00",
    })
    return records


def write_synthetic_settlements(output_dir: Path, *, seed: int = 42, count: int = 5) -> None:
    """Write deterministic CSV and JSON settlement files to a shield-validated directory."""
    safe_dir = ClientPathShield.validate_output_path(output_dir)
    safe_dir.mkdir(parents=True, exist_ok=True)
    rows = build_synthetic_settlement_records(seed=seed, count=count)

    csv_path = safe_dir / "synthetic_settlement.csv"
    with csv_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=_FIELDNAMES, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)

    json_path = safe_dir / "synthetic_settlement.json"
    json_path.write_text(json.dumps(rows, indent=2) + "\n", encoding="utf-8")


def main() -> None:
    """CLI entrypoint for generating synthetic D+1 settlement extracts."""
    parser = argparse.ArgumentParser(description="Generate synthetic D+1 settlement files.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path.home() / ".twl-gateway" / "synthetic",
        help="Destination directory outside protected C.O.R.E. repositories.",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--count", type=int, default=5)
    args = parser.parse_args()
    write_synthetic_settlements(args.output_dir, seed=args.seed, count=args.count)


if __name__ == "__main__":
    main()
