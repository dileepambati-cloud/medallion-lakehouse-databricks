import random
import shutil
from datetime import date, timedelta
from pathlib import Path

import pytest

from generate_landing import write_day, write_reference


@pytest.fixture(scope="module")
def built_once(spark, tmp_path_factory):
    """Four separate daily loads, the way the job would run them - leaves lots of small files.
    Built once per module; each test gets its own copy (a Delta table is just a folder)."""
    from lakehouse.config import Paths
    from lakehouse.pipeline import run_all
    root = tmp_path_factory.mktemp("maintenance")
    paths = Paths(landing=str(root / "landing"), lakehouse=str(root / "lakehouse"))
    rng = random.Random(3)
    landing = Path(paths.landing)
    write_reference(landing, rng)
    for i in range(4):
        write_day(landing, rng, i, date(2026, 11, 1) + timedelta(days=i), files_per_day=2, rows_per_file=60)
        run_all(spark, paths)
    return paths


@pytest.fixture
def daily(built_once, paths):
    shutil.copytree(built_once.landing, paths.landing)
    shutil.copytree(built_once.lakehouse, paths.lakehouse)
    return paths


def load(spark, paths, layer, name):
    return spark.read.format("delta").load(paths.table(layer, name))


def test_optimize_compacts_without_changing_data(spark, daily):
    from lakehouse.maintenance import file_count, optimize
    before_files = file_count(spark, daily, "silver", "rx_claims")
    before = load(spark, daily, "silver", "rx_claims").selectExpr("count(*) n", "sum(total_cost) s").first()

    result = optimize(spark, daily, "silver", "rx_claims", zorder_by=["fill_date", "pharmacy_id"])

    after_files = file_count(spark, daily, "silver", "rx_claims")
    after = load(spark, daily, "silver", "rx_claims").selectExpr("count(*) n", "sum(total_cost) s").first()
    assert before_files > 1
    assert after_files < before_files
    assert result["files_removed"] == before_files
    assert (after.n, after.s) == (before.n, before.s)


def test_history_records_operations(spark, daily):
    from lakehouse.maintenance import history, optimize
    optimize(spark, daily, "gold", "daily_rx_spend")
    ops = [r.operation for r in history(spark, daily, "gold", "daily_rx_spend").collect()]
    assert ops[0] == "OPTIMIZE"
    assert "WRITE" in ops                      # the overwrite / replaceWhere builds


def test_time_travel_shows_earlier_state(spark, daily):
    from lakehouse.maintenance import read_as_of
    first = read_as_of(spark, daily, "gold", "daily_rx_spend", version=0)
    now = load(spark, daily, "gold", "daily_rx_spend")
    assert first.count() == 1                  # after day one there was one date
    assert now.count() == 4


def test_time_travel_args(spark, daily):
    from lakehouse.maintenance import read_as_of
    with pytest.raises(ValueError):
        read_as_of(spark, daily, "gold", "daily_rx_spend")
    with pytest.raises(ValueError):
        read_as_of(spark, daily, "gold", "daily_rx_spend", version=0, timestamp="2026-11-01")


def test_restore_rolls_back(spark, daily):
    from lakehouse.maintenance import history, restore
    restore(spark, daily, "gold", "daily_rx_spend", version=0)
    assert load(spark, daily, "gold", "daily_rx_spend").count() == 1
    assert history(spark, daily, "gold", "daily_rx_spend", limit=1).first().operation == "RESTORE"


def test_vacuum_refuses_short_retention_by_default(spark, daily):
    from lakehouse.maintenance import vacuum
    with pytest.raises(ValueError, match="allow_short_retention"):
        vacuum(spark, daily, "silver", "rx_claims", retain_hours=0)


def test_vacuum_removes_old_files_and_ends_time_travel(spark, daily):
    from lakehouse.maintenance import optimize, read_as_of, vacuum
    optimize(spark, daily, "silver", "rx_claims")
    removed = vacuum(spark, daily, "silver", "rx_claims", retain_hours=0, allow_short_retention=True)
    assert removed > 0
    assert load(spark, daily, "silver", "rx_claims").count() > 0       # current version still fine
    from py4j.protocol import Py4JJavaError
    from pyspark.errors import PySparkException
    with pytest.raises((Py4JJavaError, PySparkException)):     # version 0's files are gone
        read_as_of(spark, daily, "silver", "rx_claims", version=0).collect()
    # the safety check is switched back on afterwards
    assert spark.conf.get("spark.databricks.delta.retentionDurationCheck.enabled") == "true"


def test_run_maintenance_covers_every_table(spark, daily):
    from lakehouse.maintenance import PLAN, run_maintenance
    out = run_maintenance(spark, daily, retain_hours=0, allow_short_retention=True)
    assert set(out) == {f"{layer}.{name}" for layer, name in PLAN}
    assert out["silver.rx_claims"]["files_removed"] > 1
    total = load(spark, daily, "gold", "daily_rx_spend").selectExpr("sum(net_spend)").first()[0]
    assert total is not None and total > 0


def test_maintain_task(spark, paths, monkeypatch):
    from lakehouse.tasks import parse_args, run
    monkeypatch.setenv("LAKEHOUSE_HOME", str(Path(paths.landing).parent))
    assert run(parse_args(["--task", "maintain"]), spark=spark) == {"maintain": {}}   # nothing built yet
