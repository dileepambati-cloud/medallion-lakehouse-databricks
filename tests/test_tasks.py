import tomllib
from pathlib import Path

import pytest
import yaml

from lakehouse.tasks import QualityGateError, check_quarantine, parse_args, resolve_paths

ROOT = Path(__file__).resolve().parents[1]


def test_args_defaults():
    a = parse_args(["--task", "silver"])
    assert a.task == "silver" and a.catalog is None
    assert a.bronze_mode == "auto" and a.max_quarantine_pct == 5.0


def test_unknown_task_rejected():
    with pytest.raises(SystemExit):
        parse_args(["--task", "platinum"])


def test_catalog_paths():
    p = resolve_paths("rx_lakehouse_dev")
    assert p.landing_for("rx_claims") == "/Volumes/rx_lakehouse_dev/landing/files/rx_claims"
    assert p.table("gold", "daily_rx_spend") == "rx_lakehouse_dev.gold.daily_rx_spend"
    assert p.checkpoint("bronze", "rx_claims") == "/Volumes/rx_lakehouse_dev/bronze/_checkpoints/rx_claims"


def test_local_paths_without_catalog(monkeypatch, tmp_path):
    monkeypatch.setenv("LAKEHOUSE_HOME", str(tmp_path))
    p = resolve_paths(None)
    assert p.catalog is None and p.landing == str(tmp_path / "landing")


@pytest.mark.parametrize("read,quarantined,limit,fails", [
    (0, 0, 5, False),        # nothing new - nothing to judge
    (1000, 50, 5, False),    # exactly at the limit is fine
    (1000, 51, 5, True),
    (200, 3, 2, False),
    (200, 5, 2, True),
])
def test_quarantine_gate(read, quarantined, limit, fails):
    result = {"read": read, "valid": read - quarantined, "quarantined": quarantined}
    if fails:
        with pytest.raises(QualityGateError, match="quarantined"):
            check_quarantine(result, limit)
    else:
        check_quarantine(result, limit)


# --- the bundle has to line up with the package, or deploys fail late -------

def bundle():
    main = yaml.safe_load((ROOT / "databricks.yml").read_text())
    job = yaml.safe_load((ROOT / "resources" / "rx_lakehouse_job.yml").read_text())
    return main, job["resources"]["jobs"]["rx_lakehouse_daily"]


def test_job_tasks_run_in_layer_order():
    _, job = bundle()
    tasks = {t["task_key"]: t for t in job["tasks"]}
    assert list(tasks) == ["bronze", "silver", "gold"]
    assert tasks["silver"]["depends_on"] == [{"task_key": "bronze"}]
    assert tasks["gold"]["depends_on"] == [{"task_key": "silver"}]
    for key, t in tasks.items():
        params = t["python_wheel_task"]["parameters"]
        assert params[params.index("--task") + 1] == key
        parse_args([p.replace("${var.catalog}", "c").replace("${var.max_quarantine_pct}", "5")
                    for p in params])                  # every task's parameters must parse


def test_job_entry_point_matches_package():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    _, job = bundle()
    package = project["name"].replace("-", "_")
    for t in job["tasks"]:
        wt = t["python_wheel_task"]
        assert wt["package_name"] == package
        assert wt["entry_point"] in project["scripts"]
    assert project["scripts"]["lakehouse-task"] == "lakehouse.tasks:main"


def test_prod_target_is_stricter():
    main, job = bundle()
    prod = main["targets"]["prod"]
    assert prod["mode"] == "production" and "run_as" in prod
    default_limit = float(main["variables"]["max_quarantine_pct"]["default"])
    assert float(prod["variables"]["max_quarantine_pct"]) < default_limit
    assert job["max_concurrent_runs"] == 1


def test_uc_setup_creates_what_the_code_expects():
    sql = (ROOT / "sql" / "unity_catalog_setup.sql").read_text()
    for obj in ("SCHEMA IF NOT EXISTS landing", "SCHEMA IF NOT EXISTS bronze",
                "SCHEMA IF NOT EXISTS silver", "SCHEMA IF NOT EXISTS gold",
                "VOLUME IF NOT EXISTS landing.files", "VOLUME IF NOT EXISTS bronze._checkpoints"):
        assert obj in sql


def test_run_all_locally(spark, paths, monkeypatch):
    from generate_landing import generate
    from lakehouse.tasks import run
    monkeypatch.setenv("LAKEHOUSE_HOME", str(Path(paths.landing).parent))
    generate(paths.landing, days=2, files_per_day=1, rows_per_file=100)
    out = run(parse_args(["--task", "all", "--max-quarantine-pct", "10"]), spark=spark)
    assert out["bronze"] == {"mode": "batch", "files": 2, "rows": 200}
    assert out["silver"]["read"] == 200
    assert out["gold"]["dates_rebuilt"] == 2


def test_silver_gate_fails_the_task(spark, paths, monkeypatch):
    from generate_landing import generate
    from lakehouse.tasks import run
    monkeypatch.setenv("LAKEHOUSE_HOME", str(Path(paths.landing).parent))
    generate(paths.landing, days=1, files_per_day=1, rows_per_file=300)
    run(parse_args(["--task", "bronze"]), spark=spark)
    with pytest.raises(QualityGateError):
        run(parse_args(["--task", "silver", "--max-quarantine-pct", "0"]), spark=spark)


def test_maintenance_job_is_weekly_and_separate():
    job = yaml.safe_load((ROOT / "resources" / "rx_lakehouse_maintenance_job.yml").read_text())
    job = job["resources"]["jobs"]["rx_lakehouse_maintenance"]
    assert job["schedule"]["quartz_cron_expression"].endswith("SUN")
    (task,) = job["tasks"]
    params = task["python_wheel_task"]["parameters"]
    args = parse_args([p.replace("${var.catalog}", "c") for p in params])
    assert args.task == "maintain" and args.retain_hours >= 168
