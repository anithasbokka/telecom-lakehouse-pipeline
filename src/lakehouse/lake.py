"""Spark session and table I/O. Every read and write in the pipeline goes through `Lake`.

The storage format is a setting: `parquet` needs nothing beyond PySpark, and
`delta` adds ACID tables through delta-spark. The transformations do not know
which one they run on.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

FORMATS = ("parquet", "delta")


def build_spark(fmt: str = "parquet", app_name: str = "lakehouse") -> SparkSession:
    if fmt not in FORMATS:
        raise ValueError(f"format must be one of {FORMATS}, got {fmt!r}")
    builder = (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        # Overwrite only the partitions present in the DataFrame being written.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    )
    if fmt == "delta":
        from delta import configure_spark_with_delta_pip  # pip install '.[delta]'

        builder = configure_spark_with_delta_pip(
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
                "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
            )
        )
    return builder.getOrCreate()


class Lake:
    """Tables addressed as <root>/<layer>/<name>."""

    def __init__(self, spark: SparkSession, root: str | Path, fmt: str = "parquet"):
        if fmt not in FORMATS:
            raise ValueError(f"format must be one of {FORMATS}, got {fmt!r}")
        self.spark = spark
        self.root = Path(root)
        self.fmt = fmt

    def path(self, layer: str, name: str) -> str:
        return str(self.root / layer / name)

    def exists(self, layer: str, name: str) -> bool:
        path = Path(self.path(layer, name))
        return path.is_dir() and any(path.iterdir())

    def read(self, layer: str, name: str) -> DataFrame:
        return self.spark.read.format(self.fmt).load(self.path(layer, name))

    def write(self, df: DataFrame, layer: str, name: str, *, partition_by: str | None = None) -> None:
        """Overwrite a table, or only the partitions in `df` when `partition_by` is set.

        `df` may be derived from the table being overwritten, so it is
        materialised first; Parquet would otherwise delete files it is still reading.
        """
        path = self.path(layer, name)
        writer = df.localCheckpoint(eager=True).write.format(self.fmt).mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(partition_by).option("partitionOverwriteMode", "dynamic")
        else:
            writer = writer.option("overwriteSchema", "true")
        writer.save(path)
        self.spark.catalog.refreshByPath(path)
