"""Run one batch end to end: bronze, silver, gold, quality checks, reconciliation."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from . import bronze, gold, quality, reconcile, silver
from .lake import FORMATS, Lake, build_spark


def run_batch(spark: SparkSession, lake: Lake, raw_root: str | Path, batch_date: str) -> dict:
    """Process one batch date. Re-running the same date gives the same tables."""
    this_batch = F.col("batch_date") == batch_date
    if lake.exists("gold", "dim_subscriber"):
        # Checked before anything is written, so a refused batch leaves the lake untouched.
        gold.check_batch_order(lake.read("gold", "dim_subscriber"), batch_date)

    # Bronze: land the files as they arrived.
    lake.write(bronze.read_csv_batch(spark, raw_root, "subscribers", batch_date), "bronze", "subscribers", partition_by="batch_date")
    lake.write(bronze.read_usage_batch(spark, raw_root, batch_date), "bronze", "usage", partition_by="batch_date")
    lake.write(bronze.read_csv_batch(spark, raw_root, "invoices", batch_date), "bronze", "invoices", partition_by="batch_date")

    # Silver: clean each entity; rejects go to one quarantine table.
    plans = silver.clean_plans(bronze.read_plans(spark, raw_root))
    lake.write(plans, "silver", "plans")

    subscribers = silver.clean_subscribers(lake.read("bronze", "subscribers").where(this_batch), plans)
    lake.write(subscribers.valid, "silver", "subscribers", partition_by="batch_date")
    snapshot = lake.read("silver", "subscribers").where(this_batch)

    usage = silver.clean_usage(lake.read("bronze", "usage").where(this_batch), snapshot)
    lake.write(usage.valid, "silver", "usage", partition_by="batch_date")
    invoices = silver.clean_invoices(lake.read("bronze", "invoices").where(this_batch), snapshot)
    lake.write(invoices.valid, "silver", "invoices", partition_by="batch_date")

    cleaned = {"subscribers": subscribers, "usage": usage, "invoices": invoices}
    quarantine = None
    for entity, result in cleaned.items():
        rows = silver.to_quarantine(result.rejects, entity)
        quarantine = rows if quarantine is None else quarantine.unionByName(rows)
    lake.write(quarantine, "silver", "quarantine", partition_by="batch_date")

    # Gold: dimension first, then the facts that point at it.
    existing = lake.read("gold", "dim_subscriber") if lake.exists("gold", "dim_subscriber") else None
    lake.write(gold.apply_scd2(existing, snapshot, batch_date), "gold", "dim_subscriber")
    dim_subscriber = lake.read("gold", "dim_subscriber")
    lake.write(plans, "gold", "dim_plan")
    lake.write(gold.build_fact_usage_daily(lake.read("silver", "usage"), dim_subscriber), "gold", "fact_usage_daily")
    lake.write(gold.build_fact_invoice(lake.read("silver", "invoices"), dim_subscriber), "gold", "fact_invoice")
    lake.write(gold.build_dim_date(lake.read("gold", "fact_usage_daily"), lake.read("gold", "fact_invoice")), "gold", "dim_date")

    tables = {name: lake.read("gold", name) for name in ("dim_subscriber", "dim_plan", "dim_date", "fact_usage_daily", "fact_invoice")}
    checks = quality.run_checks(tables)

    quarantined = lake.read("silver", "quarantine").where(this_batch)
    reconciliations = []
    for entity, result in cleaned.items():
        reconciliations.append(
            reconcile.row_counts(
                entity,
                lake.read("bronze", entity).where(this_batch).count(),
                lake.read("silver", entity).where(this_batch).count(),
                quarantined.where(F.col("entity") == entity).count(),
                result.duplicates,
            )
        )
    reconciliations.append(
        reconcile.totals("usage_quantity_silver_to_gold", lake.read("silver", "usage"), "quantity", tables["fact_usage_daily"], "quantity")
    )
    reconciliations.append(
        reconcile.totals("invoice_amount_silver_to_gold", lake.read("silver", "invoices"), "amount", tables["fact_invoice"], "amount")
    )

    summary = {
        "batch_date": batch_date,
        "format": lake.fmt,
        "rows": {
            entity: {
                "bronze": int(r.expected),
                "silver": lake.read("silver", entity).where(this_batch).count(),
                "quarantined": quarantined.where(F.col("entity") == entity).count(),
                "duplicates": cleaned[entity].duplicates,
            }
            for entity, r in zip(cleaned, reconciliations)
        },
        "quality": [{"check": c.name, "table": c.table, "failed_rows": c.failed_rows} for c in checks],
        "reconciliation": [{"name": r.name, "expected": str(r.expected), "actual": str(r.actual), "passed": r.passed} for r in reconciliations],
    }
    ops = lake.root / "ops"
    ops.mkdir(parents=True, exist_ok=True)
    (ops / f"run_{batch_date}.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    # Fail after the run report is written, so there is something to debug with.
    quality.raise_on_failure(checks)
    reconcile.raise_on_failure(reconciliations)
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="lakehouse")
    commands = parser.add_subparsers(dest="command", required=True)

    gen = commands.add_parser("generate", help="write synthetic raw files")
    gen.add_argument("--raw", default="data/raw")
    gen.add_argument("--dates", nargs="+", required=True, help="batch dates, ascending, YYYY-MM-DD")
    gen.add_argument("--subscribers", type=int, default=200)
    gen.add_argument("--seed", type=int, default=7)

    run = commands.add_parser("run", help="process one batch date")
    run.add_argument("--raw", default="data/raw")
    run.add_argument("--lake", default="data/lake")
    run.add_argument("--batch-date", required=True)
    run.add_argument("--format", choices=FORMATS, default=os.environ.get("LAKEHOUSE_FORMAT", "parquet"))

    args = parser.parse_args(argv)
    if args.command == "generate":
        from .generate import generate

        manifests = generate(args.raw, args.dates, args.subscribers, args.seed)
        print(f"wrote {len(manifests)} batch(es) to {args.raw}")
        return 0

    spark = build_spark(args.format)
    try:
        summary = run_batch(spark, Lake(spark, args.lake, args.format), args.raw, args.batch_date)
    except (quality.DataQualityError, reconcile.ReconciliationError, gold.OutOfOrderBatchError, FileNotFoundError) as error:
        print(f"FAILED: {error}", file=sys.stderr)
        return 1
    finally:
        spark.stop()
    print(json.dumps(summary["rows"], indent=2))
    print(f"{len(summary['quality'])} quality checks and {len(summary['reconciliation'])} reconciliations passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
