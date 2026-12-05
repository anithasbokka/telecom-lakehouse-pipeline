"""Silver: typed, de-duplicated, validated records. Bad rows are quarantined, not dropped.

Each cleaner returns `Cleaned(valid, rejects, duplicates)`. Every bronze row ends
up in exactly one of the three, which is what the reconciliation step checks.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

USAGE_TYPES = ("data_mb", "voice_min", "sms")
METADATA = ("source_file", "ingested_at", "batch_date")


@dataclass(frozen=True)
class Cleaned:
    valid: DataFrame
    rejects: DataFrame  # original columns plus reject_reason
    duplicates: int


def _dedupe(df: DataFrame, key: str) -> tuple[DataFrame, int]:
    """Keep one row per key. Rows with a null key are kept so a rule can reject them."""
    df = df.localCheckpoint(eager=True)
    ordered = Window.partitionBy(key).orderBy(F.col("ingested_at"), F.col("source_file"))
    keyed = df.where(F.col(key).isNotNull()).withColumn("_rn", F.row_number().over(ordered))
    unique = keyed.where("_rn = 1").drop("_rn").unionByName(df.where(F.col(key).isNull()))
    unique = unique.localCheckpoint(eager=True)
    return unique, df.count() - unique.count()


def _split(df: DataFrame, rules: list[tuple[str, F.Column]]) -> tuple[DataFrame, DataFrame]:
    """Tag each row with the first rule it breaks. `rules` are (reason, is_bad) pairs."""
    reason = F.coalesce(*[F.when(is_bad, F.lit(name)) for name, is_bad in rules])
    tagged = df.withColumn("reject_reason", reason)
    return tagged.where("reject_reason IS NULL").drop("reject_reason"), tagged.where("reject_reason IS NOT NULL")


def _known(df: DataFrame, reference: DataFrame, key: str, flag: str) -> DataFrame:
    keys = reference.select(F.col(key).alias("_ref_key")).distinct()
    return df.join(keys, df[key] == keys["_ref_key"], "left").withColumn(flag, F.col("_ref_key").isNotNull()).drop("_ref_key")


def clean_plans(raw: DataFrame) -> DataFrame:
    return raw.select(
        "plan_id",
        "plan_name",
        F.expr("try_cast(monthly_fee AS decimal(12,2))").alias("monthly_fee"),
        F.expr("try_cast(data_allowance_gb AS int)").alias("data_allowance_gb"),
    )


def clean_subscribers(bronze: DataFrame, plans: DataFrame) -> Cleaned:
    unique, duplicates = _dedupe(bronze, "subscriber_id")
    typed = _known(unique, plans, "plan_id", "_plan_known").withColumn(
        "_activation", F.expr("try_cast(activation_date AS date)")
    )
    valid, rejects = _split(
        typed,
        [
            ("missing_subscriber_id", F.col("subscriber_id").isNull()),
            ("unknown_plan", ~F.col("_plan_known")),
            ("invalid_activation_date", F.col("_activation").isNull()),
        ],
    )
    valid = valid.select(
        "subscriber_id", "plan_id", "state", "status", F.col("_activation").alias("activation_date"), *METADATA
    )
    return Cleaned(valid, rejects.drop("_plan_known", "_activation"), duplicates)


def clean_usage(bronze: DataFrame, subscribers: DataFrame) -> Cleaned:
    unique, duplicates = _dedupe(bronze, "event_id")
    typed = (
        _known(unique, subscribers, "subscriber_id", "_subscriber_known")
        .withColumn("_quantity", F.expr("try_cast(quantity AS decimal(18,3))"))
        .withColumn("_event_ts", F.expr("try_cast(event_ts AS timestamp)"))
    )
    valid, rejects = _split(
        typed,
        [
            ("missing_event_id", F.col("event_id").isNull()),
            ("missing_subscriber_id", F.col("subscriber_id").isNull()),
            ("invalid_timestamp", F.col("_event_ts").isNull()),
            ("invalid_quantity", F.col("_quantity").isNull() | (F.col("_quantity") < 0)),
            ("invalid_usage_type", ~F.coalesce(F.col("usage_type").isin(*USAGE_TYPES), F.lit(False))),
            ("unknown_subscriber", ~F.col("_subscriber_known")),
        ],
    )
    valid = valid.select(
        "event_id",
        "subscriber_id",
        F.col("_event_ts").alias("event_ts"),
        F.to_date("_event_ts").alias("event_date"),
        "usage_type",
        F.col("_quantity").alias("quantity"),
        *METADATA,
    )
    return Cleaned(valid, rejects.drop("_subscriber_known", "_quantity", "_event_ts"), duplicates)


def clean_invoices(bronze: DataFrame, subscribers: DataFrame) -> Cleaned:
    unique, duplicates = _dedupe(bronze, "invoice_id")
    typed = (
        _known(unique, subscribers, "subscriber_id", "_subscriber_known")
        .withColumn("_amount", F.expr("try_cast(amount AS decimal(12,2))"))
        .withColumn("_bill_date", F.expr("try_cast(bill_date AS date)"))
    )
    valid, rejects = _split(
        typed,
        [
            ("missing_invoice_id", F.col("invoice_id").isNull()),
            ("missing_subscriber_id", F.col("subscriber_id").isNull()),
            ("invalid_bill_date", F.col("_bill_date").isNull()),
            ("invalid_amount", F.col("_amount").isNull() | (F.col("_amount") < 0)),
            ("unknown_subscriber", ~F.col("_subscriber_known")),
        ],
    )
    valid = valid.select(
        "invoice_id", "subscriber_id", F.col("_bill_date").alias("bill_date"), F.col("_amount").alias("amount"), *METADATA
    )
    return Cleaned(valid, rejects.drop("_subscriber_known", "_amount", "_bill_date"), duplicates)


def to_quarantine(rejects: DataFrame, entity: str) -> DataFrame:
    """One schema for every entity: the rejected record is kept whole, as JSON."""
    payload = [c for c in rejects.columns if c not in ("reject_reason", "batch_date")]
    return rejects.select(
        F.lit(entity).alias("entity"),
        "reject_reason",
        F.to_json(F.struct(*payload)).alias("record"),
        F.current_timestamp().alias("quarantined_at"),
        "batch_date",
    )
