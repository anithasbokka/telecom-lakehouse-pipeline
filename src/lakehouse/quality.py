"""Data quality checks on the gold layer. A check is a name and a query that returns the bad rows."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Check:
    name: str
    table: str
    failing_rows: Callable[[dict[str, DataFrame]], DataFrame]


@dataclass(frozen=True)
class CheckResult:
    name: str
    table: str
    failed_rows: int

    @property
    def passed(self) -> bool:
        return self.failed_rows == 0


class DataQualityError(RuntimeError):
    pass


def _duplicates(table: str, column: str):
    return lambda t: t[table].groupBy(column).count().where("count > 1")


def _nulls(table: str, column: str):
    return lambda t: t[table].where(F.col(column).isNull())


def _orphans(fact: str, dim: str, key: str):
    return lambda t: t[fact].join(t[dim].select(key), key, "left_anti")


def _not_one_current(t: dict[str, DataFrame]) -> DataFrame:
    return (
        t["dim_subscriber"]
        .groupBy("subscriber_id")
        .agg(F.sum(F.col("is_current").cast("int")).alias("current_rows"))
        .where("current_rows <> 1")
    )


def _broken_validity(t: dict[str, DataFrame]) -> DataFrame:
    """Versions must chain: each valid_to equals the next valid_from, and only the last is open."""
    ordered = Window.partitionBy("subscriber_id").orderBy("valid_from")
    chained = t["dim_subscriber"].withColumn("next_from", F.lead("valid_from").over(ordered))
    return chained.where(
        (F.col("next_from").isNull() & F.col("valid_to").isNotNull())
        | (F.col("next_from").isNotNull() & (F.col("valid_to").isNull() | (F.col("valid_to") != F.col("next_from"))))
        | (F.col("valid_to").isNotNull() & (F.col("valid_to") <= F.col("valid_from")))
    )


GOLD_CHECKS: list[Check] = [
    Check("subscriber_sk_is_unique", "dim_subscriber", _duplicates("dim_subscriber", "subscriber_sk")),
    Check("one_current_version_per_subscriber", "dim_subscriber", _not_one_current),
    Check("versions_form_an_unbroken_chain", "dim_subscriber", _broken_validity),
    Check("usage_has_subscriber", "fact_usage_daily", _nulls("fact_usage_daily", "subscriber_sk")),
    Check("usage_subscriber_exists", "fact_usage_daily", _orphans("fact_usage_daily", "dim_subscriber", "subscriber_sk")),
    Check("usage_date_exists", "fact_usage_daily", _orphans("fact_usage_daily", "dim_date", "date_key")),
    Check("usage_quantity_not_negative", "fact_usage_daily", lambda t: t["fact_usage_daily"].where("quantity < 0")),
    Check("invoice_id_is_unique", "fact_invoice", _duplicates("fact_invoice", "invoice_id")),
    Check("invoice_has_subscriber", "fact_invoice", _nulls("fact_invoice", "subscriber_sk")),
    Check("invoice_subscriber_exists", "fact_invoice", _orphans("fact_invoice", "dim_subscriber", "subscriber_sk")),
    Check("invoice_plan_exists", "fact_invoice", _orphans("fact_invoice", "dim_plan", "plan_id")),
]


def run_checks(tables: dict[str, DataFrame], checks: list[Check] = GOLD_CHECKS) -> list[CheckResult]:
    return [CheckResult(c.name, c.table, c.failing_rows(tables).count()) for c in checks]


def raise_on_failure(results: list[CheckResult]) -> None:
    failed = [r for r in results if not r.passed]
    if failed:
        detail = "; ".join(f"{r.table}.{r.name}: {r.failed_rows} rows" for r in failed)
        raise DataQualityError(f"{len(failed)} data quality check(s) failed: {detail}")
