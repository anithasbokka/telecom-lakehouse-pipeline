from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from lakehouse import quality, reconcile
from lakehouse.generate import generate
from lakehouse.lake import Lake
from lakehouse.pipeline import run_batch

DATES = ["2026-11-01", "2026-11-02"]


@pytest.fixture(scope="module")
def run(spark, fmt, tmp_path_factory):
    """Generate two batches and run them in order, once for the whole module."""
    root = tmp_path_factory.mktemp("lakehouse")
    raw = root / "raw"
    manifests = generate(raw, DATES, subscribers=60, seed=11)
    lake = Lake(spark, root / "lake", fmt)
    summaries = {d: run_batch(spark, lake, raw, d) for d in DATES}
    return {"lake": lake, "raw": raw, "manifests": manifests, "summaries": summaries}


def test_generator_is_deterministic(tmp_path):
    first = generate(tmp_path / "a", DATES, subscribers=20, seed=3)
    second = generate(tmp_path / "b", DATES, subscribers=20, seed=3)
    assert first == second
    assert (tmp_path / "a/usage/batch_date=2026-11-02/usage.jsonl").read_text() == (
        tmp_path / "b/usage/batch_date=2026-11-02/usage.jsonl"
    ).read_text()


@pytest.mark.parametrize("batch_date", DATES)
def test_row_counts_match_what_the_generator_injected(run, batch_date):
    manifest, rows = run["manifests"][batch_date], run["summaries"][batch_date]["rows"]
    for entity in ("usage", "invoices"):
        assert rows[entity]["bronze"] == manifest[entity]["raw_rows"]
        assert rows[entity]["silver"] == manifest[entity]["valid"]
        assert rows[entity]["duplicates"] == manifest[entity]["duplicates"]
        assert rows[entity]["quarantined"] == sum(manifest[entity]["rejects"].values())


def test_quarantine_records_the_reason_for_each_reject(run):
    manifest = run["manifests"]["2026-11-01"]
    rows = (
        run["lake"].read("silver", "quarantine").where("batch_date = '2026-11-01'").groupBy("entity", "reject_reason").count().collect()
    )
    found = {(r.entity, r.reject_reason): r["count"] for r in rows}
    expected = {("usage", k): v for k, v in manifest["usage"]["rejects"].items()}
    expected.update({("invoices", k): v for k, v in manifest["invoices"]["rejects"].items()})
    assert found == expected


def test_invoice_total_in_gold_equals_the_valid_source_total(run):
    expected = sum(Decimal(m["invoices"]["valid_amount_total"]) for m in run["manifests"].values())
    actual = run["lake"].read("gold", "fact_invoice").agg(F.sum("amount")).first()[0]
    assert actual == expected


def test_plan_changes_create_history_and_nothing_else_does(run):
    dim = run["lake"].read("gold", "dim_subscriber")
    changed = set(run["manifests"]["2026-11-02"]["plan_changes"])
    with_history = {r.subscriber_id for r in dim.groupBy("subscriber_id").count().where("count > 1").collect()}
    assert with_history == changed
    assert dim.where("is_current").count() == run["manifests"]["2026-11-02"]["subscribers"]


def test_facts_use_the_plan_that_was_in_force_on_the_day(run):
    lake = run["lake"]
    subscriber_id = run["manifests"]["2026-11-02"]["plan_changes"][0]
    dim = lake.read("gold", "dim_subscriber").where(F.col("subscriber_id") == subscriber_id)
    old = dim.where("NOT is_current").first()
    new = dim.where("is_current").first()
    invoices = {r.date_key: r for r in lake.read("gold", "fact_invoice").where(F.col("subscriber_sk").isin(old.subscriber_sk, new.subscriber_sk)).collect()}
    assert invoices[20261101].subscriber_sk == old.subscriber_sk and invoices[20261101].plan_id == old.plan_id
    assert invoices[20261102].subscriber_sk == new.subscriber_sk and invoices[20261102].plan_id == new.plan_id


def test_every_quality_check_and_reconciliation_passed(run):
    for summary in run["summaries"].values():
        assert all(c["failed_rows"] == 0 for c in summary["quality"])
        assert all(r["passed"] for r in summary["reconciliation"])
        assert len(summary["quality"]) == len(quality.GOLD_CHECKS)


def test_rerunning_the_latest_batch_is_idempotent(run, spark):
    lake = run["lake"]
    names = ("dim_subscriber", "fact_usage_daily", "fact_invoice", "dim_date")
    before = {n: sorted(map(tuple, lake.read("gold", n).collect()), key=repr) for n in names}
    silver_before = lake.read("silver", "usage").count()
    run_batch(spark, lake, run["raw"], "2026-11-02")
    assert {n: sorted(map(tuple, lake.read("gold", n).collect()), key=repr) for n in names} == before
    assert lake.read("silver", "usage").count() == silver_before


def test_quality_checks_catch_a_broken_dimension(run):
    lake = run["lake"]
    tables = {n: lake.read("gold", n) for n in ("dim_subscriber", "dim_plan", "dim_date", "fact_usage_daily", "fact_invoice")}
    tables["dim_subscriber"] = tables["dim_subscriber"].withColumn("is_current", F.lit(True))
    results = {r.name: r for r in quality.run_checks(tables)}
    assert not results["one_current_version_per_subscriber"].passed
    assert results["versions_form_an_unbroken_chain"].passed  # dates are untouched
    assert results["subscriber_sk_is_unique"].passed
    with pytest.raises(quality.DataQualityError, match="one_current_version_per_subscriber"):
        quality.raise_on_failure(list(results.values()))

    # Re-open every closed version: the date chain is now broken as well.
    tables["dim_subscriber"] = lake.read("gold", "dim_subscriber").withColumn("valid_to", F.lit(None).cast("date"))
    results = {r.name: r for r in quality.run_checks(tables)}
    changed = len(run["manifests"]["2026-11-02"]["plan_changes"])
    assert results["versions_form_an_unbroken_chain"].failed_rows == changed


def test_reconciliation_fails_when_a_row_goes_missing():
    result = reconcile.row_counts("usage", bronze_rows=100, valid_rows=90, rejected_rows=6, duplicates=3)
    assert not result.passed
    with pytest.raises(reconcile.ReconciliationError, match="expected 100, got 99"):
        reconcile.raise_on_failure([result])


def test_missing_raw_batch_is_a_clear_error(run, spark):
    with pytest.raises(FileNotFoundError, match="2030-01-01"):
        run_batch(spark, run["lake"], run["raw"], "2030-01-01")


def test_out_of_order_batch_is_refused_before_anything_is_written(run, spark):
    from lakehouse.gold import OutOfOrderBatchError

    lake = run["lake"]
    before = lake.read("bronze", "usage").count()
    with pytest.raises(OutOfOrderBatchError):
        run_batch(spark, lake, run["raw"], "2026-11-01")
    assert lake.read("bronze", "usage").count() == before
