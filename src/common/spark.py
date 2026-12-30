"""SparkSession factory.

On Databricks the session already exists (serverless). Locally we build a
Delta-enabled session via delta-spark's helper.
"""
from pyspark.sql import SparkSession

from common.config import IS_LOCAL


def get_spark() -> SparkSession:
    if not IS_LOCAL:
        return SparkSession.builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.master("local[*]")
        .appName("training-lakehouse-local")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")  # tiny data; avoid 200 empty tasks
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
