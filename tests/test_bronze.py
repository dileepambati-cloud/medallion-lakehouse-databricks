from datetime import date

from generate_landing import generate, write_day

EXPECTED_FIELDS = {"claim_id", "member_id", "pharmacy_id", "ndc", "fill_date", "quantity",
                   "days_supply", "ingredient_cost", "dispensing_fee", "claim_status", "submitted_at"}


def bronze(spark, paths):
    return spark.read.format("delta").load(paths.table("bronze", "rx_claims"))


def test_first_load_keeps_every_line(spark, paths):
    from lakehouse.bronze import BRONZE_COLUMNS, ingest_new_files
    generate(paths.landing, days=2, files_per_day=2, rows_per_file=50)

    result = ingest_new_files(spark, paths)
    assert result == {"files": 4, "rows": 200}

    df = bronze(spark, paths)
    assert df.columns == BRONZE_COLUMNS
    assert df.count() == 200                      # malformed lines are kept too
    assert df.where("_source_file is null or _ingested_at is null").count() == 0


def test_rerun_is_idempotent_and_picks_up_only_new_files(spark, paths):
    import random

    from lakehouse.bronze import ingest_new_files
    generate(paths.landing, days=1, files_per_day=2, rows_per_file=40)
    assert ingest_new_files(spark, paths)["files"] == 2
    assert ingest_new_files(spark, paths) == {"files": 0, "rows": 0}     # nothing new

    from pathlib import Path
    write_day(Path(paths.landing), random.Random(5), 3, date(2026, 11, 4), files_per_day=1, rows_per_file=40)
    assert ingest_new_files(spark, paths) == {"files": 1, "rows": 40}
    assert bronze(spark, paths).count() == 120
    assert bronze(spark, paths).select("_source_file").distinct().count() == 3


def test_drift_detection_finds_copay(spark, paths):
    from lakehouse.bronze import detect_new_fields, ingest_new_files
    generate(paths.landing, days=3, files_per_day=1, rows_per_file=60)
    ingest_new_files(spark, paths)

    drift = detect_new_fields(spark, bronze(spark, paths), EXPECTED_FIELDS)
    assert set(drift) == {"copay_amount"}
    assert "2026-11-03" in drift["copay_amount"]


def test_normalize_path():
    from lakehouse.utils import normalize_path
    assert normalize_path("file:///tmp/a%20b/x.json") == "/tmp/a b/x.json"
    assert normalize_path("file:/tmp/x.json") == "/tmp/x.json"
    assert normalize_path("dbfs:/landing/x.json") == "dbfs:/landing/x.json"
