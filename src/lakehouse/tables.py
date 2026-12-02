"""
Read/write Delta tables the same way locally (folders) and on Databricks
(Unity Catalog names), so the layer code never has to care which one it is.
"""
from delta.tables import DeltaTable

from .config import Paths


def exists(spark, paths: Paths, layer, name):
    target = paths.table(layer, name)
    if paths.catalog:
        return spark.catalog.tableExists(target)
    return DeltaTable.isDeltaTable(spark, target)


def read(spark, paths: Paths, layer, name):
    """DataFrame for the table, or None if it hasn't been created yet."""
    if not exists(spark, paths, layer, name):
        return None
    target = paths.table(layer, name)
    return spark.table(target) if paths.catalog else spark.read.format("delta").load(target)


def delta_table(spark, paths: Paths, layer, name):
    target = paths.table(layer, name)
    return DeltaTable.forName(spark, target) if paths.catalog else DeltaTable.forPath(spark, target)


def _save(writer, paths, layer, name):
    if paths.catalog:
        writer.saveAsTable(paths.table(layer, name))
    else:
        writer.save(paths.table(layer, name))


def append(df, paths: Paths, layer, name):
    _save(df.write.format("delta").mode("append"), paths, layer, name)


def overwrite(df, paths: Paths, layer, name, replace_where=None):
    """Full overwrite, or only the rows matching `replace_where` when given."""
    w = df.write.format("delta").mode("overwrite")
    if replace_where:
        w = w.option("replaceWhere", replace_where)
    else:
        w = w.option("overwriteSchema", "true")
    _save(w, paths, layer, name)
