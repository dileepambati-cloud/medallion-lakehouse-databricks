import json
import random
from datetime import date
from pathlib import Path

import pytest

from generate_landing import generate, write_day


@pytest.fixture
def loaded(spark, paths):
    """Three days of landing data pushed through bronze."""
    from lakehouse.bronze import ingest_new_files
    generate(paths.landing, days=3, files_per_day=2, rows_per_file=150)
    ingest_new_files(spark, paths)
    return paths


def table(spark, paths, layer, name):
    return spark.read.format("delta").load(paths.table(layer, name))


def test_every_bronze_row_lands_in_exactly_one_place(spark, loaded):
    from lakehouse.silver import process_rx_claims
    result = process_rx_claims(spark, loaded)

    bronze_rows = table(spark, loaded, "bronze", "rx_claims").count()
    silver = table(spark, loaded, "silver", "rx_claims")
    quarantine = table(spark, loaded, "silver", "rx_claims_quarantine")

    assert result["read"] == bronze_rows == 900
    assert result["valid"] + result["quarantined"] == bronze_rows
    assert silver.count() == result["valid"]
    assert quarantine.count() == result["quarantined"]
    assert 0 < result["quarantined"] < bronze_rows * 0.08


def test_quarantine_reasons(spark, loaded):
    from lakehouse.silver import process_rx_claims
    process_rx_claims(spark, loaded)
    q = table(spark, loaded, "silver", "rx_claims_quarantine")
    reasons = {r["reason"] for r in q.selectExpr("explode(failed_rules) as reason").collect()}
    assert "valid_json" in reasons            # truncated lines
    assert "quantity_is_number" in reasons    # "thirty"


def test_types_and_derived_columns(spark, loaded):
    from lakehouse.silver import SILVER_COLUMNS, process_rx_claims
    process_rx_claims(spark, loaded)
    s = table(spark, loaded, "silver", "rx_claims")
    assert s.columns == SILVER_COLUMNS
    types = dict(s.dtypes)
    assert types["fill_date"] == "date" and types["quantity"] == "int"
    assert types["total_cost"].startswith("decimal")
    assert s.where("is_reversal and quantity >= 0").count() == 0
    assert s.where("not is_reversal and quantity < 0").count() == 0
    assert s.select("claim_id").distinct().count() == s.count()


def test_copay_only_from_day_three(spark, loaded):
    from lakehouse.silver import process_rx_claims
    process_rx_claims(spark, loaded)
    s = table(spark, loaded, "silver", "rx_claims")
    assert s.where("fill_date < '2026-11-03' and copay_amount is not null").count() == 0
    assert s.where("fill_date = '2026-11-03' and copay_amount is not null").count() > 0


def test_rerun_is_a_noop(spark, loaded):
    from lakehouse.silver import process_rx_claims
    process_rx_claims(spark, loaded)
    before = table(spark, loaded, "silver", "rx_claims").count()
    assert process_rx_claims(spark, loaded) == {"read": 0, "valid": 0, "quarantined": 0}
    assert table(spark, loaded, "silver", "rx_claims").count() == before


def test_new_day_is_incremental(spark, loaded):
    from lakehouse.bronze import ingest_new_files
    from lakehouse.silver import process_rx_claims
    process_rx_claims(spark, loaded)
    rng = random.Random(9)
    write_day(Path(loaded.landing), rng, 3, date(2026, 11, 4), files_per_day=1, rows_per_file=100)
    ingest_new_files(spark, loaded)
    assert process_rx_claims(spark, loaded)["read"] == 100


def test_redelivered_claim_updates_in_place(spark, loaded):
    from lakehouse.bronze import ingest_new_files
    from lakehouse.silver import process_rx_claims
    process_rx_claims(spark, loaded)
    s = table(spark, loaded, "silver", "rx_claims")
    victim = s.where("claim_status = 'PAID'").orderBy("claim_id").first()

    # the source re-sends the same claim later, now reversed
    landing = Path(loaded.landing) / "rx_claims" / "2026-11-05"
    landing.mkdir(parents=True)
    rec = {
        "claim_id": victim["claim_id"], "member_id": victim["member_id"],
        "pharmacy_id": victim["pharmacy_id"], "ndc": victim["ndc"],
        "fill_date": str(victim["fill_date"]), "quantity": -victim["quantity"],
        "days_supply": victim["days_supply"], "ingredient_cost": float(victim["ingredient_cost"]),
        "dispensing_fee": float(victim["dispensing_fee"]), "claim_status": "REVERSED",
        "submitted_at": "2026-11-05T09:00:00+00:00",
    }
    (landing / "rx_claims_0001.json").write_text(json.dumps(rec) + "\n")
    ingest_new_files(spark, loaded)
    process_rx_claims(spark, loaded)

    after = table(spark, loaded, "silver", "rx_claims")
    assert after.count() == s.count()                            # updated, not duplicated
    row = after.where(f"claim_id = '{victim['claim_id']}'").first()
    assert row["claim_status"] == "REVERSED" and row["quantity"] == -victim["quantity"]


def test_reference_tables(spark, loaded):
    from lakehouse.silver import load_reference
    counts = load_reference(spark, loaded)
    assert counts == {"ndc": 10, "pharmacies": 40}
    ndc = table(spark, loaded, "silver", "ndc")
    assert dict(ndc.dtypes)["is_generic"] == "boolean"
    assert ndc.where("is_generic").count() == 6
