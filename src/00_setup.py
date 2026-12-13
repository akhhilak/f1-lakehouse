# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC Creates the schemas and volumes the pipeline uses. Safe to run again.
# MAGIC
# MAGIC | Schema | Holds |
# MAGIC |---|---|
# MAGIC | `f1_raw` | Volumes: `landing` (raw files) and `checkpoints` (Auto Loader state) |
# MAGIC | `f1_bronze` | Raw data as Delta tables, plus source file and load time |
# MAGIC | `f1_silver` | Cleaned, typed, deduplicated tables |
# MAGIC | `f1_gold` | Reporting tables |
# MAGIC | `f1_ops` | Data quality log |

# COMMAND ----------

from f1 import config as C

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")

for schema in [C.RAW_SCHEMA, C.BRONZE_SCHEMA, C.SILVER_SCHEMA, C.GOLD_SCHEMA, C.OPS_SCHEMA]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{C.RAW_SCHEMA}.{C.LANDING_VOLUME}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{C.RAW_SCHEMA}.{C.CHECKPOINT_VOLUME}")

print("Upload the landing files to:", C.landing_path(catalog))
