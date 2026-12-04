"""
Delta table maintenance and time travel.

    optimize()      compact small files, optionally Z-ORDER by the columns queries filter on
    vacuum()        delete files no longer referenced by any version inside the retention window
    history()       DESCRIBE HISTORY as a DataFrame
    read_as_of()    time travel: read a table at a version or timestamp
    restore()       roll a table back to an earlier version

Daily appends and MERGEs leave many small files behind; OPTIMIZE rewrites them into
fewer, larger ones. VACUUM then removes the old files, which also limits how far back
time travel can go - so the retention window is a trade-off, and the default here is
7 days (the Delta default). Anything shorter has to be asked for explicitly.

On Databricks with predictive optimization turned on for the catalog, OPTIMIZE / VACUUM
run automatically and the weekly job can be switched off.
"""
from contextlib import contextmanager
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import tables
from .config import Paths

DEFAULT_RETAIN_HOURS = 168

# what to do per table. bronze is partitioned by _ingest_date, so plain compaction;
# silver claims get Z-ordered on the columns gold and analysts filter by.
PLAN = {
    ("bronze", "rx_claims"): [],
    ("silver", "rx_claims"): ["fill_date", "pharmacy_id"],
    ("silver", "rx_claims_quarantine"): [],
    ("gold", "daily_rx_spend"): [],
    ("gold", "pharmacy_kpis"): [],
    ("gold", "drug_spend"): [],
}


def file_count(spark: SparkSession, paths: Paths, layer, name) -> int:
    return tables.delta_table(spark, paths, layer, name).detail().first()["numFiles"]


def optimize(spark: SparkSession, paths: Paths, layer, name, zorder_by=None) -> dict:
    builder = tables.delta_table(spark, paths, layer, name).optimize()
    result = builder.executeZOrderBy(*zorder_by) if zorder_by else builder.executeCompaction()
    m = result.select("metrics.numFilesAdded", "metrics.numFilesRemoved").first()
    return {"files_added": m["numFilesAdded"], "files_removed": m["numFilesRemoved"]}


@contextmanager
def _short_retention_allowed(spark):
    key = "spark.databricks.delta.retentionDurationCheck.enabled"
    before = spark.conf.get(key, "true")
    spark.conf.set(key, "false")
    try:
        yield
    finally:
        spark.conf.set(key, before)


def vacuum(spark: SparkSession, paths: Paths, layer, name,
           retain_hours=DEFAULT_RETAIN_HOURS, allow_short_retention=False) -> int:
    """Returns how many files were removed from storage."""
    if retain_hours < DEFAULT_RETAIN_HOURS and not allow_short_retention:
        raise ValueError(
            f"retain_hours={retain_hours} is under {DEFAULT_RETAIN_HOURS}h: time travel and any "
            "running streams reading old files would break. Pass allow_short_retention=True if intended."
        )
    before = file_count_on_disk(spark, paths, layer, name)
    dt = tables.delta_table(spark, paths, layer, name)
    if retain_hours < DEFAULT_RETAIN_HOURS:
        with _short_retention_allowed(spark):
            dt.vacuum(retain_hours)
    else:
        dt.vacuum(retain_hours)
    return before - file_count_on_disk(spark, paths, layer, name)


def file_count_on_disk(spark, paths, layer, name):
    """Data files physically present (local tables only - catalog tables report -1)."""
    if paths.catalog:
        return -1
    root = Path(paths.table(layer, name))
    return sum(1 for p in root.rglob("*.parquet") if "_delta_log" not in p.parts)


def history(spark: SparkSession, paths: Paths, layer, name, limit=None) -> DataFrame:
    dt = tables.delta_table(spark, paths, layer, name)
    h = dt.history(limit) if limit else dt.history()
    return h.select("version", "timestamp", "operation", "operationMetrics").orderBy(F.col("version").desc())


def read_as_of(spark: SparkSession, paths: Paths, layer, name, version=None, timestamp=None) -> DataFrame:
    if (version is None) == (timestamp is None):
        raise ValueError("give exactly one of version / timestamp")
    reader = spark.read.format("delta")
    reader = reader.option("versionAsOf", version) if version is not None \
        else reader.option("timestampAsOf", str(timestamp))
    target = paths.table(layer, name)
    return reader.table(target) if paths.catalog else reader.load(target)


def restore(spark: SparkSession, paths: Paths, layer, name, version) -> dict:
    m = tables.delta_table(spark, paths, layer, name).restoreToVersion(version).first().asDict()
    return {"restored_to": version, "files_removed": m.get("num_removed_files"),
            "files_restored": m.get("num_restored_files")}


def run_maintenance(spark: SparkSession, paths: Paths, retain_hours=DEFAULT_RETAIN_HOURS,
                    allow_short_retention=False) -> dict:
    """OPTIMIZE then VACUUM every table in PLAN that exists. Returns per-table results."""
    out = {}
    for (layer, name), zorder in PLAN.items():
        if not tables.exists(spark, paths, layer, name):
            continue
        result = optimize(spark, paths, layer, name, zorder or None)
        result["vacuumed"] = vacuum(spark, paths, layer, name, retain_hours, allow_short_retention)
        out[f"{layer}.{name}"] = result
    return out
