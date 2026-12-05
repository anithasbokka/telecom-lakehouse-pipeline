"""Gold: a star schema. Facts join to the subscriber version that was true on the event date."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

TRACKED = ("plan_id", "state", "status")  # a change in any of these opens a new version
DIM_COLUMNS = (
    "subscriber_sk",
    "subscriber_id",
    *TRACKED,
    "activation_date",
    "valid_from",
    "valid_to",
    "is_current",
)


def _surrogate_key() -> F.Column:
    # Deterministic, so a re-run produces the same keys and facts stay joinable.
    return F.sha2(F.concat_ws("|", "subscriber_id", F.col("valid_from").cast("string")), 256)


class OutOfOrderBatchError(ValueError):
    pass


def check_batch_order(existing: DataFrame | None, batch_date: str) -> None:
    """Refuse a batch older than the newest dimension version; it would rewrite history."""
    if existing is None:
        return
    latest = existing.agg(F.max("valid_from")).first()[0]
    if latest is not None and latest.isoformat() > batch_date:
        raise OutOfOrderBatchError(
            f"batch {batch_date} is older than the latest dimension version ({latest}); "
            "out-of-order batches would rewrite history"
        )


def apply_scd2(existing: DataFrame | None, snapshot: DataFrame, batch_date: str) -> DataFrame:
    """Type 2 slowly changing dimension for subscribers.

    `snapshot` is the full list of subscribers as of `batch_date`. A subscriber
    whose tracked attributes changed gets their current version closed
    (valid_to = batch_date) and a new one opened. Validity is [valid_from, valid_to).
    Subscribers missing from the snapshot are left as they are.
    """
    day = F.lit(batch_date).cast("date")
    incoming = snapshot.select("subscriber_id", *TRACKED, "activation_date")

    if existing is None:
        return (
            incoming.withColumn("valid_from", F.col("activation_date"))
            .withColumn("valid_to", F.lit(None).cast("date"))
            .withColumn("is_current", F.lit(True))
            .withColumn("subscriber_sk", _surrogate_key())
            .select(*DIM_COLUMNS)
        )

    check_batch_order(existing, batch_date)

    history = existing.where(~F.col("is_current"))
    current = existing.where(F.col("is_current"))

    def fingerprint(alias: str) -> F.Column:
        return F.concat_ws("|", *[F.coalesce(F.col(f"{alias}.{c}"), F.lit("")) for c in TRACKED])

    joined = current.alias("cur").join(incoming.alias("new"), "subscriber_id", "left")
    is_changed = F.col("new.plan_id").isNotNull() & (fingerprint("cur") != fingerprint("new"))

    kept = joined.where(~is_changed).select("cur.*")
    closed = (
        joined.where(is_changed)
        .select("cur.*")
        .withColumn("valid_to", day)
        .withColumn("is_current", F.lit(False))
    )
    opened_for_changed = joined.where(is_changed).select(
        "subscriber_id", *[F.col(f"new.{c}").alias(c) for c in TRACKED], F.col("new.activation_date").alias("activation_date")
    ).withColumn("valid_from", day)
    opened_for_new = incoming.join(current.select("subscriber_id"), "subscriber_id", "left_anti").withColumn(
        "valid_from", F.least(F.col("activation_date"), day)
    )
    opened = (
        opened_for_changed.unionByName(opened_for_new)
        .withColumn("valid_to", F.lit(None).cast("date"))
        .withColumn("is_current", F.lit(True))
        .withColumn("subscriber_sk", _surrogate_key())
    )
    return (
        history.select(*DIM_COLUMNS)
        .unionByName(kept.select(*DIM_COLUMNS))
        .unionByName(closed.select(*DIM_COLUMNS))
        .unionByName(opened.select(*DIM_COLUMNS))
    )


def _as_of(facts: DataFrame, dim: DataFrame, date_column: str) -> DataFrame:
    """Attach the subscriber_sk of the version valid on `date_column`."""
    versions = dim.select(
        F.col("subscriber_id").alias("_sid"), "subscriber_sk", F.col("plan_id").alias("plan_id"), "valid_from", "valid_to"
    )
    condition = (
        (facts["subscriber_id"] == versions["_sid"])
        & (facts[date_column] >= versions["valid_from"])
        & (versions["valid_to"].isNull() | (facts[date_column] < versions["valid_to"]))
    )
    return facts.join(versions, condition, "left").drop("_sid", "valid_from", "valid_to")


def _date_key(column: str) -> F.Column:
    return F.date_format(column, "yyyyMMdd").cast("int")


def build_fact_usage_daily(usage: DataFrame, dim: DataFrame) -> DataFrame:
    """Grain: one row per subscriber version, day and usage type."""
    return (
        _as_of(usage, dim, "event_date")
        .groupBy(_date_key("event_date").alias("date_key"), "subscriber_sk", "plan_id", "usage_type")
        .agg(F.sum("quantity").cast("decimal(18,3)").alias("quantity"), F.count("*").alias("event_count"))
    )


def build_fact_invoice(invoices: DataFrame, dim: DataFrame) -> DataFrame:
    """Grain: one row per invoice."""
    return _as_of(invoices, dim, "bill_date").select(
        "invoice_id", _date_key("bill_date").alias("date_key"), "subscriber_sk", "plan_id", "amount"
    )


def build_dim_date(*date_keys: DataFrame) -> DataFrame:
    """A row for every day between the earliest and latest fact date."""
    keys = date_keys[0].select("date_key")
    for other in date_keys[1:]:
        keys = keys.unionByName(other.select("date_key"))
    bounds = keys.select(F.to_date(F.col("date_key").cast("string"), "yyyyMMdd").alias("d")).agg(
        F.min("d").alias("start"), F.max("d").alias("end")
    )
    days = bounds.where("start IS NOT NULL").select(F.explode(F.sequence("start", "end")).alias("date"))
    return days.select(
        _date_key("date").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.month("date").alias("month"),
        F.dayofmonth("date").alias("day"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )
