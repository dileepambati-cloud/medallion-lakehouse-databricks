"""
Silver: typed, validated, one row per claim.

    bronze.rx_claims (raw_json)
        -> parse with an all-string schema (a text "thirty" can't break the parser)
        -> cast to real types into *_int / *_d helper columns
        -> evaluate expectations (src/lakehouse/expectations.py)
             pass -> MERGE into silver.rx_claims on claim_id (latest submission wins)
             fail -> append to silver.rx_claims_quarantine with the failed rule names

Incremental: only bronze rows ingested after the newest `_bronze_ingested_at`
already processed (silver or quarantine) are read, so re-running is a no-op.
Every bronze row ends up in exactly one of the two tables.
"""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from .config import Paths
from .expectations import RX_CLAIM_RULES, failed_rules_expr

RAW_FIELDS = ["claim_id", "member_id", "pharmacy_id", "ndc", "fill_date", "quantity", "days_supply",
              "ingredient_cost", "dispensing_fee", "claim_status", "submitted_at",
              "copay_amount"]          # copay_amount: new in the feed from 2026-11-03, null before

# everything as string first - typing happens after, where failures can be caught
RAW_SCHEMA = StructType([StructField(f, StringType(), True) for f in RAW_FIELDS])

SILVER_COLUMNS = [
    "claim_id", "member_id", "pharmacy_id", "ndc", "fill_date", "quantity", "days_supply",
    "ingredient_cost", "dispensing_fee", "copay_amount", "total_cost", "claim_status",
    "is_reversal", "submitted_at", "_source_file", "_bronze_ingested_at", "_silver_updated_at",
]
QUARANTINE_COLUMNS = ["raw_json", "failed_rules", "_source_file", "_bronze_ingested_at", "_quarantined_at"]


def _read(spark, paths, layer, name):
    target = paths.table(layer, name)
    if paths.catalog:
        return spark.table(target) if spark.catalog.tableExists(target) else None
    return spark.read.format("delta").load(target) if DeltaTable.isDeltaTable(spark, target) else None


def _write_append(df, paths, layer, name):
    w = df.write.format("delta").mode("append")
    if paths.catalog:
        w.saveAsTable(paths.table(layer, name))
    else:
        w.save(paths.table(layer, name))


def last_processed(spark, paths):
    """Newest bronze _ingested_at already handled by silver or quarantine."""
    marks = []
    for name in ("rx_claims", "rx_claims_quarantine"):
        df = _read(spark, paths, "silver", name)
        if df is not None:
            marks.append(df.agg(F.max("_bronze_ingested_at")).first()[0])
    marks = [m for m in marks if m is not None]
    return max(marks) if marks else None


def parse_and_validate(bronze: DataFrame) -> DataFrame:
    """Bronze rows -> parsed + typed columns + `failed_rules` array (empty = good)."""
    parsed = bronze.withColumn("_parsed", F.from_json("raw_json", RAW_SCHEMA))
    for f in RAW_FIELDS:
        parsed = parsed.withColumn(f, F.col(f"_parsed.{f}"))

    typed = (
        parsed
        .withColumn("quantity_int", F.expr("try_cast(quantity AS INT)"))
        .withColumn("days_supply_int", F.expr("try_cast(days_supply AS INT)"))
        .withColumn("ingredient_cost_d", F.expr("try_cast(ingredient_cost AS DECIMAL(12,2))"))
        .withColumn("dispensing_fee_d", F.expr("try_cast(dispensing_fee AS DECIMAL(12,2))"))
        .withColumn("copay_d", F.expr("try_cast(copay_amount AS DECIMAL(12,2))"))
        .withColumn("fill_date_d", F.expr("try_cast(fill_date AS DATE)"))
        .withColumn("submitted_ts", F.expr("try_cast(submitted_at AS TIMESTAMP)"))
    )
    return typed.withColumn("failed_rules", F.expr(failed_rules_expr(RX_CLAIM_RULES)))


def to_silver_rows(valid: DataFrame) -> DataFrame:
    rows = valid.select(
        "claim_id", "member_id", "pharmacy_id", "ndc",
        F.col("fill_date_d").alias("fill_date"),
        F.col("quantity_int").alias("quantity"),
        F.col("days_supply_int").alias("days_supply"),
        F.col("ingredient_cost_d").alias("ingredient_cost"),
        F.col("dispensing_fee_d").alias("dispensing_fee"),
        F.col("copay_d").alias("copay_amount"),
        (F.col("ingredient_cost_d") + F.col("dispensing_fee_d")).alias("total_cost"),
        "claim_status",
        (F.col("claim_status") == "REVERSED").alias("is_reversal"),
        F.col("submitted_ts").alias("submitted_at"),
        "_source_file",
        F.col("_ingested_at").alias("_bronze_ingested_at"),
        F.current_timestamp().alias("_silver_updated_at"),
    )
    # same claim twice in one batch: keep the latest submission
    latest = Window.partitionBy("claim_id").orderBy(F.col("submitted_at").desc(),
                                                    F.col("_bronze_ingested_at").desc())
    return rows.withColumn("_rn", F.row_number().over(latest)).where("_rn = 1").drop("_rn")


def merge_into_silver(spark: SparkSession, paths: Paths, rows: DataFrame):
    target = paths.table("silver", "rx_claims")
    existing = _read(spark, paths, "silver", "rx_claims")
    if existing is None:
        _write_append(rows.select(*SILVER_COLUMNS), paths, "silver", "rx_claims")
        return
    table = DeltaTable.forName(spark, target) if paths.catalog else DeltaTable.forPath(spark, target)
    (
        table.alias("t")
        .merge(rows.alias("s"), "t.claim_id = s.claim_id")
        # only overwrite with a newer submission - an old file replayed late can't roll back a claim
        .whenMatchedUpdateAll(condition="s.submitted_at >= t.submitted_at")
        .whenNotMatchedInsertAll()
        .execute()
    )


def process_rx_claims(spark: SparkSession, paths: Paths) -> dict:
    bronze = _read(spark, paths, "bronze", "rx_claims")
    if bronze is None:
        return {"read": 0, "valid": 0, "quarantined": 0}

    mark = last_processed(spark, paths)
    if mark is not None:
        bronze = bronze.where(F.col("_ingested_at") > F.lit(mark))

    checked = parse_and_validate(bronze).cache()
    total = checked.count()
    if total == 0:
        checked.unpersist()
        return {"read": 0, "valid": 0, "quarantined": 0}

    valid = checked.where(F.size("failed_rules") == 0)
    bad = checked.where(F.size("failed_rules") > 0)
    n_valid, n_bad = valid.count(), bad.count()

    if n_bad:
        _write_append(
            bad.select("raw_json", "failed_rules", "_source_file",
                       F.col("_ingested_at").alias("_bronze_ingested_at"),
                       F.current_timestamp().alias("_quarantined_at")),
            paths, "silver", "rx_claims_quarantine")
    if n_valid:
        merge_into_silver(spark, paths, to_silver_rows(valid))

    checked.unpersist()
    return {"read": total, "valid": n_valid, "quarantined": n_bad}


def load_reference(spark: SparkSession, paths: Paths) -> dict:
    """Small full-refresh reference tables: drug (NDC) list and pharmacy directory."""
    ndc = (
        spark.read.option("header", True).csv(paths.landing_for("ndc"))
        .select("ndc", "drug_name",
                F.col("is_generic").cast("boolean").alias("is_generic"),
                F.col("unit_cost").cast("decimal(12,4)").alias("unit_cost"))
    )
    pharmacies = (
        spark.read.option("header", True).csv(paths.landing_for("pharmacies"))
        .select("pharmacy_id", "pharmacy_name", "chain", "state",
                F.col("is_mail_order").cast("boolean").alias("is_mail_order"))
    )
    for name, df in (("ndc", ndc), ("pharmacies", pharmacies)):
        w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        if paths.catalog:
            w.saveAsTable(paths.table("silver", name))
        else:
            w.save(paths.table("silver", name))
    return {"ndc": ndc.count(), "pharmacies": pharmacies.count()}
