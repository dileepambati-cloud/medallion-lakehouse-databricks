"""
Where things live. One place to switch between a local folder layout and
Databricks (Unity Catalog volumes + catalog.schema tables).

Local:       landing/  ->  lakehouse/bronze/rx_claims  (Delta folders)
Databricks:  /Volumes/<catalog>/landing/files  ->  <catalog>.bronze.rx_claims
"""
import os
from dataclasses import dataclass
from pathlib import Path

from .spark import on_databricks


@dataclass(frozen=True)
class Paths:
    landing: str
    lakehouse: str
    catalog: str | None = None

    def table(self, layer, name):
        """Delta location (local) or catalog table name (Databricks)."""
        if self.catalog:
            return f"{self.catalog}.{layer}.{name}"
        return str(Path(self.lakehouse) / layer / name)

    def checkpoint(self, layer, name):
        base = f"/Volumes/{self.catalog}/{layer}/_checkpoints" if self.catalog \
            else str(Path(self.lakehouse) / "_checkpoints" / layer)
        return f"{base}/{name}"

    def landing_for(self, dataset):
        return f"{self.landing.rstrip('/')}/{dataset}"


def default_paths():
    if on_databricks():
        catalog = os.getenv("LAKEHOUSE_CATALOG", "rx_lakehouse")
        return Paths(landing=f"/Volumes/{catalog}/landing/files", lakehouse="", catalog=catalog)
    root = Path(os.getenv("LAKEHOUSE_HOME", Path.cwd()))
    return Paths(landing=str(root / "landing"), lakehouse=str(root / "lakehouse"))
