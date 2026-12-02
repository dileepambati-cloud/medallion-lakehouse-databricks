"""
Run the whole lakehouse locally: landing -> bronze -> silver -> gold.

    python scripts/generate_landing.py
    python scripts/run_pipeline.py            # prints row counts per layer
    python scripts/run_pipeline.py --show     # also prints the daily gold table
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse.config import default_paths  # noqa: E402
from lakehouse.pipeline import run_all  # noqa: E402
from lakehouse.spark import get_spark  # noqa: E402


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--show", action="store_true", help="print gold.daily_rx_spend at the end")
    args = ap.parse_args()

    spark = get_spark("lakehouse-local")
    paths = default_paths()
    print(json.dumps(run_all(spark, paths), indent=2, default=str))

    if args.show:
        (spark.read.format("delta").load(paths.table("gold", "daily_rx_spend"))
         .drop("_silver_watermark", "_built_at").orderBy("fill_date").show(truncate=False))
    spark.stop()


if __name__ == "__main__":
    main()
