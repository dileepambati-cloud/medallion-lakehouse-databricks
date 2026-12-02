"""
Spark session helper.

On Databricks a session already exists and Delta is built in, so we just
return it. Locally / in CI we build one with the delta-spark package.
"""
import os


def on_databricks():
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def get_spark(app_name="medallion-lakehouse", warehouse_dir=None):
    from pyspark.sql import SparkSession

    if on_databricks():
        return SparkSession.builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")          # tiny local data
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")        # keeps test / CI logs readable
        .config("spark.databricks.delta.snapshotPartitions", "2")  # default 50 is overkill locally
        .config("spark.sql.session.timeZone", "UTC")
    )
    if warehouse_dir:
        builder = builder.config("spark.sql.warehouse.dir", warehouse_dir)
    return configure_spark_with_delta_pip(builder).getOrCreate()
