# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver reference tables
# MAGIC Circuits, races, drivers and constructors: cleaned, typed and deduplicated. These are small, so each run rebuilds them in full.
# MAGIC
# MAGIC | Table | Issue in landing data | Fix |
# MAGIC |---|---|---|
# MAGIC | circuits | 2 rows with blank `circuitId` (copies of Villeneuve and Losail); Dijon and Indianapolis listed twice | Drop blank keys, keep one row per circuit |
# MAGIC | races | 5 races repeated (2025 British GP three times); 2026 calendar has no results yet | One row per season + round; gold flags `has_results` |
# MAGIC | drivers | Nested `name` object, lowercase text, 9 drivers missing DOB/nationality, Arvid Lindblad under two ids | Flatten, title-case, `has_full_profile` flag; duplicate flagged in DQ |
# MAGIC | constructors | 2 missing Wikipedia URLs (Audi, Cadillac) | Kept, URL is optional |

# COMMAND ----------

from f1 import config as C
from f1 import transforms as T

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")

def bronze(name):
    return spark.table(C.table(catalog, C.BRONZE_SCHEMA, name))

def write_silver(df, name, comment):
    target = C.table(catalog, C.SILVER_SCHEMA, name)
    (df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target))
    spark.sql(f"COMMENT ON TABLE {target} IS '{comment}'")
    return spark.table(target).count()

# COMMAND ----------

counts = {
    "circuits": write_silver(T.clean_circuits(bronze("circuits")), "circuits", "One row per circuit."),
    "races": write_silver(T.clean_races(bronze("races")), "races", "One row per season and round, including races without results yet."),
    "drivers": write_silver(T.clean_drivers(bronze("drivers")), "drivers", "One row per driver id."),
    "constructors": write_silver(T.clean_constructors(bronze("constructors")), "constructors", "One row per constructor id."),
}
counts
