import json
import random
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from generate_landing import generate, write_day


@pytest.fixture
def built(spark, paths):
    """Three days through bronze and silver, gold built once."""
    from lakehouse.gold import build_gold
    from lakehouse.pipeline import run_bronze, run_silver
    generate(paths.landing, days=3, files_per_day=2, rows_per_file=150)
    run_bronze(spark, paths)
    run_silver(spark, paths)
    build_gold(spark, paths)
    return paths


def load(spark, paths, layer, name):
    return spark.read.format("delta").load(paths.table(layer, name))


def silver_net_spend(spark, paths):
    row = load(spark, paths, "silver", "rx_claims").selectExpr(
        "sum(case when claim_status = 'PAID' then total_cost else 0 end)"
        " - sum(case when claim_status = 'REVERSED' then total_cost else 0 end) as net"
    ).first()
    return row["net"]


def test_daily_one_row_per_date(spark, built):
    from lakehouse.gold import DAILY_COLUMNS
    daily = load(spark, built, "gold", "daily_rx_spend")
    assert daily.columns == DAILY_COLUMNS
    assert [str(r.fill_date) for r in daily.orderBy("fill_date").collect()] == \
        ["2026-11-01", "2026-11-02", "2026-11-03"]


def test_daily_reconciles_with_silver(spark, built):
    daily = load(spark, built, "gold", "daily_rx_spend")
    assert daily.selectExpr("sum(net_spend)").first()[0] == silver_net_spend(spark, built)

    silver = load(spark, built, "silver", "rx_claims")
    paid = silver.where("claim_status = 'PAID'").count()
    rev = silver.where("claim_status = 'REVERSED'").count()
    rej = silver.where("claim_status = 'REJECTED'").count()
    totals = daily.selectExpr("sum(paid_claims) p", "sum(reversed_claims) r",
                              "sum(rejected_claims) j", "sum(net_fills) n").first()
    assert (totals.p, totals.r, totals.j, totals.n) == (paid, rev, rej, paid - rev)


def test_rates_are_sane(spark, built):
    daily = load(spark, built, "gold", "daily_rx_spend")
    for r in daily.collect():
        assert 0 < r.generic_fill_rate < 1
        assert r.avg_cost_per_fill > 0
        assert r.net_spend == r.gross_spend - r.reversed_spend
    # copays only exist from the day the field was added to the feed
    by_day = {str(r.fill_date): r.copay_collected for r in daily.collect()}
    assert by_day["2026-11-01"] == 0 and by_day["2026-11-03"] > 0


def test_generic_rate_matches_hand_count(spark, built):
    claims = load(spark, built, "silver", "rx_claims").where("fill_date = '2026-11-02'")
    ndc = load(spark, built, "silver", "ndc")
    j = claims.join(ndc, "ndc")
    def n(where):
        return j.where(where).count()
    generic = n("is_generic and claim_status = 'PAID'") - n("is_generic and claim_status = 'REVERSED'")
    total = n("claim_status = 'PAID'") - n("claim_status = 'REVERSED'")
    row = load(spark, built, "gold", "daily_rx_spend").where("fill_date = '2026-11-02'").first()
    assert row.generic_fills == generic
    assert row.generic_fill_rate == pytest.approx(generic / total, abs=1e-4)


def test_rebuild_without_changes_does_nothing(spark, built):
    from lakehouse.gold import build_daily_rx_spend
    before = load(spark, built, "gold", "daily_rx_spend").select("fill_date", "_built_at").collect()
    assert build_daily_rx_spend(spark, built) == {"dates_rebuilt": 0}
    assert load(spark, built, "gold", "daily_rx_spend").select("fill_date", "_built_at").collect() == before


def test_new_day_only_rebuilds_that_day(spark, built):
    from lakehouse.gold import build_daily_rx_spend
    from lakehouse.pipeline import run_bronze, run_silver
    old = {str(r.fill_date): r._built_at
           for r in load(spark, built, "gold", "daily_rx_spend").collect()}

    rng = random.Random(5)
    write_day(Path(built.landing), rng, 3, date(2026, 11, 4), files_per_day=1, rows_per_file=80)
    run_bronze(spark, built)
    run_silver(spark, built)
    assert build_daily_rx_spend(spark, built) == {"dates_rebuilt": 1}

    daily = {str(r.fill_date): r for r in load(spark, built, "gold", "daily_rx_spend").collect()}
    assert set(daily) == {"2026-11-01", "2026-11-02", "2026-11-03", "2026-11-04"}
    for d, built_at in old.items():
        assert daily[d]._built_at == built_at          # untouched
    total = load(spark, built, "gold", "daily_rx_spend").selectExpr("sum(net_spend)").first()[0]
    assert total == silver_net_spend(spark, built)


def test_late_reversal_updates_its_fill_date(spark, built):
    from lakehouse.gold import build_daily_rx_spend
    from lakehouse.pipeline import run_bronze, run_silver
    silver = load(spark, built, "silver", "rx_claims")
    victim = silver.where("claim_status = 'PAID' and fill_date = '2026-11-01'").orderBy("claim_id").first()
    before = load(spark, built, "gold", "daily_rx_spend").where("fill_date = '2026-11-01'").first()

    landing = Path(built.landing) / "rx_claims" / "2026-11-06"
    landing.mkdir(parents=True)
    rec = {
        "claim_id": victim.claim_id, "member_id": victim.member_id, "pharmacy_id": victim.pharmacy_id,
        "ndc": victim.ndc, "fill_date": "2026-11-01", "quantity": -victim.quantity,
        "days_supply": victim.days_supply, "ingredient_cost": float(victim.ingredient_cost),
        "dispensing_fee": float(victim.dispensing_fee), "claim_status": "REVERSED",
        "submitted_at": "2026-11-06T10:00:00+00:00",
    }
    (landing / "rx_claims_0001.json").write_text(json.dumps(rec) + "\n")
    run_bronze(spark, built)
    run_silver(spark, built)
    assert build_daily_rx_spend(spark, built) == {"dates_rebuilt": 1}

    after = load(spark, built, "gold", "daily_rx_spend").where("fill_date = '2026-11-01'").first()
    assert after.paid_claims == before.paid_claims - 1
    assert after.reversed_claims == before.reversed_claims + 1
    assert after.net_fills == before.net_fills - 2
    assert after.net_spend == before.net_spend - 2 * victim.total_cost


def test_pharmacy_kpis(spark, built):
    kpis = load(spark, built, "gold", "pharmacy_kpis")
    assert 0 < kpis.count() <= 40
    assert kpis.select("pharmacy_id").distinct().count() == kpis.count()
    assert kpis.where("chain is null or state is null").count() == 0
    assert kpis.where("rejection_rate < 0 or rejection_rate > 1").count() == 0
    assert kpis.selectExpr("sum(net_spend)").first()[0] == silver_net_spend(spark, built)


def test_drug_spend(spark, built):
    drugs = load(spark, built, "gold", "drug_spend")
    assert drugs.count() == 10
    assert drugs.where("drug_name is null").count() == 0
    assert dict(drugs.dtypes)["share_of_spend"] == "double"
    share = drugs.selectExpr("sum(share_of_spend)").first()[0]
    assert share == pytest.approx(1.0, abs=0.001)
    top = drugs.orderBy(drugs.net_spend.desc()).first()
    assert top.drug_name == "Semaglutide Pen"          # most expensive drug by far


def test_run_all_end_to_end(spark, paths):
    from lakehouse.pipeline import run_all
    generate(paths.landing, days=2, files_per_day=1, rows_per_file=100)
    first = run_all(spark, paths)
    assert first["bronze"] == {"files": 2, "rows": 200}
    assert first["silver"]["read"] == 200
    assert first["gold"]["dates_rebuilt"] == 2

    second = run_all(spark, paths)
    assert second["bronze"]["files"] == 0
    assert second["silver"]["read"] == 0
    assert second["gold"]["dates_rebuilt"] == 0
    assert isinstance(load(spark, paths, "gold", "daily_rx_spend").first().net_spend, Decimal)
