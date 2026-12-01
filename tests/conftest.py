import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from lakehouse.spark import get_spark
    s = get_spark("tests", warehouse_dir=str(tmp_path_factory.mktemp("warehouse")))
    yield s
    s.stop()


@pytest.fixture
def paths(tmp_path):
    from lakehouse.config import Paths
    return Paths(landing=str(tmp_path / "landing"), lakehouse=str(tmp_path / "lakehouse"))
