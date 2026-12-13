# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze ingest (Auto Loader)
# MAGIC Loads each landing source into a bronze Delta table with Auto Loader.
# MAGIC
# MAGIC * `trigger(availableNow=True)`: processes only files it has not seen, then stops. Serverless needs this trigger.
# MAGIC * Schema is inferred once and stored in the checkpoint volume; new columns are added (`addNewColumns`), and values that don't fit land in `_rescued_data`.
# MAGIC * Every row records its `_source_file` and `_ingested_at` for lineage.

# COMMAND ----------

from pyspark.sql import functions as F
from f1 import config as C

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")

landing = C.landing_path(catalog)
checkpoints = C.checkpoint_path(catalog)

# COMMAND ----------

def ingest(name: str, cfg: dict) -> int:
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", cfg["format"])
        .option("cloudFiles.schemaLocation", f"{checkpoints}/{name}/_schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("pathGlobFilter", cfg["glob"])
    )
    for key, value in cfg["options"].items():
        reader = reader.option(key, value)

    source = f"{landing}/{cfg['folder']}".rstrip("/")
    stream = (
        reader.load(source)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    query = (
        stream.writeStream
        .option("checkpointLocation", f"{checkpoints}/{name}/_checkpoint")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(C.table(catalog, C.BRONZE_SCHEMA, name))
    )
    query.awaitTermination()
    # Serverless can report numInputRows as None for empty batches.
    return sum((p.get("numInputRows") or 0) for p in query.recentProgress or [])


loaded = {name: ingest(name, cfg) for name, cfg in C.SOURCES.items()}
loaded

# COMMAND ----------

display(spark.createDataFrame(
    [(n, spark.table(C.table(catalog, C.BRONZE_SCHEMA, n)).count(), loaded[n]) for n in C.SOURCES],
    "table string, total_rows long, rows_this_run long",
))
