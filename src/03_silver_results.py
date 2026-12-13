# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver session results (MERGE)
# MAGIC Race and sprint results in one fact table, `f1_silver.session_results`, upserted with a Delta `MERGE` on `result_id`.
# MAGIC
# MAGIC | Issue in landing data | Fix |
# MAGIC |---|---|
# MAGIC | Results are one JSON object per line; sprints are pretty-printed JSON arrays | Bronze reads sprints with `multiLine` |
# MAGIC | 11 rows of the 1960 Italian GP and 7 rows of the 2021 São Paulo sprint have no `season`/`round` | Filled from silver races by race date + name (`key_repaired = true`) |
# MAGIC | Repeated rows: 1960 US GP (23), 2021 São Paulo sprint (13), plus the copies above | Hash key `result_id`, keep one row, prefer the original over the repaired copy |
# MAGIC | Finishing position can repeat in one race (1950s shared drives) | Key includes driver, team and car number, not position alone |

# COMMAND ----------

from delta.tables import DeltaTable
from f1 import config as C
from f1 import transforms as T

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")

target = C.table(catalog, C.SILVER_SCHEMA, "session_results")

updates = T.build_session_results(
    spark.table(C.table(catalog, C.BRONZE_SCHEMA, "results")),
    spark.table(C.table(catalog, C.BRONZE_SCHEMA, "sprints")),
    spark.table(C.table(catalog, C.SILVER_SCHEMA, "races")),
)

# COMMAND ----------

if not spark.catalog.tableExists(target):
    updates.write.saveAsTable(target)  # 26k rows: no partitioning needed
    spark.sql(f"COMMENT ON TABLE {target} IS 'One row per driver entry per race or sprint. Key: result_id.'")
else:
    (
        DeltaTable.forName(spark, target).alias("t")
        .merge(updates.alias("s"), "t.result_id = s.result_id")
        .whenMatchedUpdateAll(condition="NOT (t.points <=> s.points AND t.position_text <=> s.position_text AND t.status <=> s.status)")
        .whenNotMatchedInsertAll()
        .execute()
    )

display(spark.sql(f"DESCRIBE HISTORY {target} LIMIT 5").select("version", "timestamp", "operation", "operationMetrics"))

# COMMAND ----------

display(spark.sql(f"""
    SELECT session_type, COUNT(*) AS entries, COUNT_IF(key_repaired) AS keys_repaired, SUM(points) AS points
    FROM {target} GROUP BY session_type
"""))
