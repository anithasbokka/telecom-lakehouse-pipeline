"""Bronze: land raw files unchanged, as strings, with ingestion metadata.

Nothing is cast or filtered here. If a silver rule turns out to be wrong, the
batch can be reprocessed from bronze without going back to the source system.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

USAGE_SCHEMA = StructType(
    [StructField(name, StringType()) for name in ("event_id", "subscriber_id", "event_ts", "usage_type", "quantity")]
)


def _with_metadata(df: DataFrame, batch_date: str) -> DataFrame:
    return (
        df.withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("batch_date", F.lit(batch_date))
    )


def _batch_dir(raw_root: str | Path, entity: str, batch_date: str) -> str:
    path = Path(raw_root) / entity / f"batch_date={batch_date}"
    if not path.is_dir():
        raise FileNotFoundError(f"no raw {entity} files for batch {batch_date}: {path}")
    return str(path)


def read_csv_batch(spark: SparkSession, raw_root: str | Path, entity: str, batch_date: str) -> DataFrame:
    df = spark.read.option("header", "true").option("inferSchema", "false").csv(_batch_dir(raw_root, entity, batch_date))
    return _with_metadata(df, batch_date)


def read_usage_batch(spark: SparkSession, raw_root: str | Path, batch_date: str) -> DataFrame:
    df = spark.read.schema(USAGE_SCHEMA).json(_batch_dir(raw_root, "usage", batch_date))
    return _with_metadata(df, batch_date)


def read_plans(spark: SparkSession, raw_root: str | Path) -> DataFrame:
    return spark.read.option("header", "true").option("inferSchema", "false").csv(str(Path(raw_root) / "plans"))
