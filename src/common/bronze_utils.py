"""Pure bronze helpers, kept out of the notebook so they're unit-testable."""
import re

from pyspark.sql import DataFrame, functions as F


def with_ingest_metadata(df: DataFrame, run_id: str) -> DataFrame:
    """Add lineage columns from the hidden `_metadata` file column.

    Must be applied directly on the file-source DataFrame, before any
    projection, or `_metadata` is no longer resolvable.
    """
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingest_run_id", F.lit(run_id))
    )


def clean_column_name(name: str) -> str:
    """'Avg HR' -> 'avg_hr'; underscore-prefixed system columns untouched."""
    if name.startswith("_"):
        return name
    return re.sub(r"[^0-9a-zA-Z_]+", "_", name).strip("_").lower()


def sanitize_columns(df: DataFrame) -> DataFrame:
    """Delta rejects spaces and ,;{}()= in names without column mapping."""
    return df.toDF(*[clean_column_name(c) for c in df.columns])
