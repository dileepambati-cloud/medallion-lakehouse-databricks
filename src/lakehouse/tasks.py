"""
Entry point for job tasks. One command, one layer:

    lakehouse-task --task bronze --catalog rx_lakehouse_dev
    lakehouse-task --task silver --catalog rx_lakehouse_dev --max-quarantine-pct 5
    lakehouse-task --task gold   --catalog rx_lakehouse_dev
    lakehouse-task --task maintain --catalog rx_lakehouse_dev       # weekly OPTIMIZE + VACUUM

On Databricks it runs as a python_wheel_task (see resources/rx_lakehouse_job.yml).
Locally, leave out --catalog and it uses ./landing and ./lakehouse.

Bronze uses Auto Loader on Databricks and the batch "new files only" reader
everywhere else (--bronze-mode overrides).
"""
import argparse
import json
import sys

from .config import Paths, default_paths
from .spark import get_spark, on_databricks

TASKS = ("bronze", "silver", "gold", "all", "maintain")


class QualityGateError(RuntimeError):
    """Raised when silver quarantines more rows than the job allows."""


def parse_args(argv=None):
    p = argparse.ArgumentParser(prog="lakehouse-task", description="Run one lakehouse layer.")
    p.add_argument("--task", required=True, choices=TASKS)
    p.add_argument("--catalog", help="Unity Catalog name; omit to run on local folders")
    p.add_argument("--bronze-mode", choices=("auto", "autoloader", "batch"), default="auto")
    p.add_argument("--max-quarantine-pct", type=float, default=5.0,
                   help="fail the silver task if more than this %% of new rows are quarantined")
    p.add_argument("--retain-hours", type=int, default=168,
                   help="VACUUM retention for the maintain task (min 168 = 7 days)")
    return p.parse_args(argv)


def resolve_paths(catalog=None) -> Paths:
    if catalog:
        return Paths(landing=f"/Volumes/{catalog}/landing/files", lakehouse="", catalog=catalog)
    return default_paths()


def check_quarantine(result: dict, max_pct: float):
    """Quality gate for a silver run. Nothing read means nothing to judge."""
    read = result.get("read", 0)
    if not read:
        return
    pct = 100.0 * result.get("quarantined", 0) / read
    if pct > max_pct:
        raise QualityGateError(
            f"{result['quarantined']} of {read} rows quarantined ({pct:.1f}%), limit is {max_pct}%"
        )


def run_bronze(spark, paths, mode="auto"):
    from .bronze import autoloader_stream, ingest_new_files
    use_autoloader = mode == "autoloader" or (mode == "auto" and on_databricks())
    if use_autoloader:
        autoloader_stream(spark, paths).awaitTermination()
        return {"mode": "autoloader"}
    return {"mode": "batch", **ingest_new_files(spark, paths)}


def run_silver(spark, paths, max_quarantine_pct=5.0):
    from . import pipeline
    result = pipeline.run_silver(spark, paths)
    check_quarantine(result, max_quarantine_pct)
    return result


def run_gold(spark, paths):
    from . import pipeline
    return pipeline.run_gold(spark, paths)


def run(args, spark=None) -> dict:
    spark = spark or get_spark("lakehouse-" + args.task)
    paths = resolve_paths(args.catalog)
    out = {}
    if args.task in ("bronze", "all"):
        out["bronze"] = run_bronze(spark, paths, args.bronze_mode)
    if args.task in ("silver", "all"):
        out["silver"] = run_silver(spark, paths, args.max_quarantine_pct)
    if args.task in ("gold", "all"):
        out["gold"] = run_gold(spark, paths)
    if args.task == "maintain":
        from .maintenance import run_maintenance
        out["maintain"] = run_maintenance(spark, paths, retain_hours=args.retain_hours)
    return out


def main(argv=None):
    args = parse_args(argv if argv is not None else sys.argv[1:])
    print(json.dumps(run(args), indent=2, default=str))


if __name__ == "__main__":
    main()
