"""
bronze -> silver -> gold in one call. Used by the local runner and, later,
as the entry point for each Databricks job task.
"""
from .bronze import ingest_new_files
from .gold import build_gold
from .silver import load_reference, process_rx_claims


def run_bronze(spark, paths):
    return ingest_new_files(spark, paths)


def run_silver(spark, paths):
    return {**load_reference(spark, paths), **process_rx_claims(spark, paths)}


def run_gold(spark, paths):
    return build_gold(spark, paths)


def run_all(spark, paths):
    return {
        "bronze": run_bronze(spark, paths),
        "silver": run_silver(spark, paths),
        "gold": run_gold(spark, paths),
    }
