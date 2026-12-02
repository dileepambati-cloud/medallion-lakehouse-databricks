"""
Gold: business-level tables for reporting, built from silver.

    gold.daily_rx_spend   one row per fill_date
    gold.pharmacy_kpis    one row per pharmacy (all time)
    gold.drug_spend       one row per NDC (all time)

Counting rules (same in every table):
  - REJECTED claims never count as fills or spend
  - a REVERSED claim cancels a fill: net_fills = paid - reversed,
    net_spend = paid total_cost - reversed total_cost
  - generic flag comes from silver.ndc; a drug missing from the reference is
    treated as brand

daily_rx_spend is incremental: only fill dates that have silver rows changed
since the last build are recomputed and swapped in with replaceWhere.
The two all-time tables are small and simply rebuilt.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import tables
from .config import Paths

DAILY_COLUMNS = [
    "fill_date", "paid_claims", "rejected_claims", "reversed_claims", "net_fills",
    "gross_spend", "reversed_spend", "net_spend", "avg_cost_per_fill", "copay_collected",
    "members", "generic_fills", "generic_fill_rate", "_silver_watermark", "_built_at",
]


def _claims_with_drug(spark, paths) -> DataFrame:
    claims = tables.read(spark, paths, "silver", "rx_claims")
    ndc = tables.read(spark, paths, "silver", "ndc")
    if ndc is None:
        return (claims.withColumn("is_generic", F.lit(False))
                .withColumn("drug_name", F.lit(None).cast("string")))
    return (
        claims.join(ndc.select("ndc", "drug_name", "is_generic"), "ndc", "left")
        .withColumn("is_generic", F.coalesce("is_generic", F.lit(False)))
    )


def _fill_sign():
    """+1 for a paid fill, -1 for a reversal, 0 for a rejection."""
    return (F.when(F.col("claim_status") == "PAID", 1)
             .when(F.col("claim_status") == "REVERSED", -1)
             .otherwise(0))


def _measures():
    sign = _fill_sign()
    paid = F.col("claim_status") == "PAID"
    rev = F.col("claim_status") == "REVERSED"
    return [
        F.sum(paid.cast("int")).alias("paid_claims"),
        F.sum((F.col("claim_status") == "REJECTED").cast("int")).alias("rejected_claims"),
        F.sum(rev.cast("int")).alias("reversed_claims"),
        F.sum(sign).alias("net_fills"),
        F.coalesce(F.sum(F.when(paid, F.col("total_cost"))), F.lit(0)).alias("gross_spend"),
        F.coalesce(F.sum(F.when(rev, F.col("total_cost"))), F.lit(0)).alias("reversed_spend"),
        F.coalesce(F.sum(sign * F.coalesce("copay_amount", F.lit(0))), F.lit(0)).alias("copay_collected"),
        F.sum(F.when(F.col("is_generic"), sign).otherwise(0)).alias("generic_fills"),
    ]


def _finish(df):
    return (
        df.withColumn("net_spend", F.col("gross_spend") - F.col("reversed_spend"))
        .withColumn("avg_cost_per_fill",
                    F.when(F.col("net_fills") > 0, F.round(F.col("net_spend") / F.col("net_fills"), 2)))
        .withColumn("generic_fill_rate",
                    F.when(F.col("net_fills") > 0, F.round(F.col("generic_fills") / F.col("net_fills"), 4)))
    )


def daily_spend(claims: DataFrame) -> DataFrame:
    paid = F.col("claim_status") == "PAID"
    return _finish(
        claims.groupBy("fill_date").agg(
            *_measures(),
            F.countDistinct(F.when(paid, F.col("member_id"))).alias("members"),
        )
    )


def build_daily_rx_spend(spark: SparkSession, paths: Paths) -> dict:
    claims = _claims_with_drug(spark, paths)
    watermark = claims.agg(F.max("_silver_updated_at")).first()[0]
    if watermark is None:
        return {"dates_rebuilt": 0}

    existing = tables.read(spark, paths, "gold", "daily_rx_spend")
    last = existing.agg(F.max("_silver_watermark")).first()[0] if existing is not None else None

    if last is None:
        dates = None                                    # first build: everything
    else:
        dates = [r[0] for r in claims.where(F.col("_silver_updated_at") > F.lit(last))
                 .select("fill_date").distinct().collect()]
        if not dates:
            return {"dates_rebuilt": 0}
        claims = claims.where(F.col("fill_date").isin(dates))

    out = (
        daily_spend(claims)
        .withColumn("_silver_watermark", F.lit(watermark))
        .withColumn("_built_at", F.current_timestamp())
        .select(*DAILY_COLUMNS)
    )
    if dates is None:
        tables.overwrite(out, paths, "gold", "daily_rx_spend")
        return {"dates_rebuilt": out.count()}

    in_list = ", ".join(f"DATE'{d.isoformat()}'" for d in sorted(dates))
    tables.overwrite(out, paths, "gold", "daily_rx_spend", replace_where=f"fill_date IN ({in_list})")
    return {"dates_rebuilt": len(dates)}


def build_pharmacy_kpis(spark: SparkSession, paths: Paths) -> int:
    claims = _claims_with_drug(spark, paths)
    per_pharmacy = _finish(claims.groupBy("pharmacy_id").agg(*_measures(), F.count("*").alias("all_claims")))
    out = per_pharmacy.withColumn(
        "rejection_rate", F.round(F.col("rejected_claims") / F.col("all_claims"), 4)
    ).drop("all_claims")

    pharmacies = tables.read(spark, paths, "silver", "pharmacies")
    if pharmacies is not None:
        out = out.join(pharmacies.select("pharmacy_id", "pharmacy_name", "chain", "state"),
                       "pharmacy_id", "left")
    out = out.withColumn("_built_at", F.current_timestamp())
    tables.overwrite(out, paths, "gold", "pharmacy_kpis")
    return out.count()


def build_drug_spend(spark: SparkSession, paths: Paths) -> int:
    claims = _claims_with_drug(spark, paths)
    per_drug = _finish(claims.groupBy("ndc", "drug_name", "is_generic").agg(*_measures()))
    total = per_drug.agg(F.sum("net_spend")).first()[0] or 0
    out = (
        per_drug.select("ndc", "drug_name", "is_generic", "net_fills", "net_spend", "avg_cost_per_fill")
        .withColumn("share_of_spend",
                    F.round((F.col("net_spend") / F.lit(total)).cast("double"), 4) if total
                    else F.lit(None).cast("double"))
        .withColumn("_built_at", F.current_timestamp())
    )
    tables.overwrite(out, paths, "gold", "drug_spend")
    return out.count()


def build_gold(spark: SparkSession, paths: Paths) -> dict:
    if not tables.exists(spark, paths, "silver", "rx_claims"):
        return {"dates_rebuilt": 0, "pharmacies": 0, "drugs": 0}
    result = build_daily_rx_spend(spark, paths)
    result["pharmacies"] = build_pharmacy_kpis(spark, paths)
    result["drugs"] = build_drug_spend(spark, paths)
    return result
