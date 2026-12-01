"""
Bronze: land the raw records exactly as received, plus where/when they came from.

Bronze never fixes or drops data - a malformed line is still a row here, so
nothing is lost and silver can decide what to do with it. Each row keeps:

    raw_json      the line as delivered
    _source_file  file it came from
    _ingested_at  load timestamp
    _ingest_date  partition column

Two ways in:
  ingest_new_files()  - plain Spark batch; works anywhere (local, CI, Databricks).
                        Only files not already in the table are read, so re-runs
                        are idempotent.
  autoloader_stream() - Databricks Auto Loader (cloudFiles); exactly-once file
                        tracking via the checkpoint, used by the Databricks job.
"""
import json

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Paths
from .utils import normalize_path

BRONZE_COLUMNS = ["raw_json", "_source_file", "_ingested_at", "_ingest_date"]


def _exists(spark: SparkSession, target: str, is_table: bool) -> bool:
    if is_table:
        return spark.catalog.tableExists(target)
    from delta.tables import DeltaTable
    return DeltaTable.isDeltaTable(spark, target)


def _read_target(spark, target, is_table):
    return spark.table(target) if is_table else spark.read.format("delta").load(target)


def already_ingested(spark: SparkSession, target: str, is_table: bool = False) -> set:
    if not _exists(spark, target, is_table):
        return set()
    rows = _read_target(spark, target, is_table).select("_source_file").distinct().collect()
    return {normalize_path(r["_source_file"]) for r in rows}


def list_files(spark: SparkSession, source_dir: str, suffix=".json") -> list:
    """All files under source_dir (any depth) - via Hadoop FS so it works for local, dbfs and volumes."""
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(source_dir)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(path):
        return []
    found, it = [], fs.listFiles(path, True)
    while it.hasNext():
        p = it.next().getPath().toString()
        if p.endswith(suffix):
            found.append(p)
    return sorted(found)


def with_bronze_metadata(df: DataFrame) -> DataFrame:
    return (
        df.withColumnRenamed("value", "raw_json")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_ingest_date", F.to_date("_ingested_at"))
        .select(*BRONZE_COLUMNS)
    )


def ingest_new_files(spark: SparkSession, paths: Paths, dataset="rx_claims") -> dict:
    """Append any landing files not yet in bronze. Returns {'files': n, 'rows': n}."""
    source = paths.landing_for(dataset)
    target = paths.table("bronze", dataset)
    is_table = paths.catalog is not None

    seen = already_ingested(spark, target, is_table)
    new_files = [f for f in list_files(spark, source) if normalize_path(f) not in seen]
    if not new_files:
        return {"files": 0, "rows": 0}

    df = with_bronze_metadata(spark.read.text(new_files).select("value", "_metadata"))
    rows = df.count()
    writer = df.write.format("delta").mode("append").partitionBy("_ingest_date")
    if is_table:
        writer.saveAsTable(target)
    else:
        writer.save(target)
    return {"files": len(new_files), "rows": rows}


def autoloader_stream(spark: SparkSession, paths: Paths, dataset="rx_claims"):
    """
    Databricks only. Incrementally picks up new files with Auto Loader and
    writes them to the bronze table; trigger(availableNow) makes it a batch-style
    job that processes everything new and stops.
    """
    source = paths.landing_for(dataset)
    target = paths.table("bronze", dataset)
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("cloudFiles.includeExistingFiles", "true")
        .load(source)
        .select("value", "_metadata")
    )
    return (
        with_bronze_metadata(stream)
        .writeStream.format("delta")
        .option("checkpointLocation", paths.checkpoint("bronze", dataset))
        .partitionBy("_ingest_date")
        .trigger(availableNow=True)
        .toTable(target)
    )


def detect_new_fields(spark: SparkSession, bronze_df: DataFrame, expected: set) -> dict:
    """
    Schema drift check: keys present in the raw JSON that the silver schema
    doesn't know about yet. Returns {field: first_file_seen}.
    """
    def keys(line):
        try:
            return sorted(json.loads(line).keys())
        except (TypeError, ValueError):
            return []

    keys_udf = F.udf(keys, "array<string>")
    found = (
        bronze_df.select(F.explode(keys_udf("raw_json")).alias("field"), "_source_file")
        .where(~F.col("field").isin(*expected))
        .groupBy("field")
        .agg(F.min("_source_file").alias("first_file"))
        .collect()
    )
    return {r["field"]: r["first_file"] for r in found}
