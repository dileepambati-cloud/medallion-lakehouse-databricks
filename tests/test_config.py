from lakehouse.config import Paths, default_paths


def test_local_paths(tmp_path, monkeypatch):
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    monkeypatch.setenv("LAKEHOUSE_HOME", str(tmp_path))
    p = default_paths()
    assert p.catalog is None
    assert p.table("bronze", "rx_claims") == str(tmp_path / "lakehouse" / "bronze" / "rx_claims")
    assert p.landing_for("rx_claims") == str(tmp_path / "landing" / "rx_claims")


def test_databricks_paths(monkeypatch):
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "15.4")
    monkeypatch.setenv("LAKEHOUSE_CATALOG", "rx_dev")
    p = default_paths()
    assert p.table("silver", "rx_claims") == "rx_dev.silver.rx_claims"
    assert p.landing_for("rx_claims") == "/Volumes/rx_dev/landing/files/rx_claims"
    assert p.checkpoint("bronze", "rx_claims") == "/Volumes/rx_dev/bronze/_checkpoints/rx_claims"


def test_paths_is_immutable():
    import dataclasses

    import pytest
    p = Paths(landing="a", lakehouse="b")
    with pytest.raises(dataclasses.FrozenInstanceError):
        p.landing = "c"
