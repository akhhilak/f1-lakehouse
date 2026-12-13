# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Data quality checks
# MAGIC Each check is a SQL query that counts the rows breaking a rule. Results are added to `f1_ops.dq_log` on every run.
# MAGIC
# MAGIC * **error**: must be 0, or the job fails.
# MAGIC * **warn / info**: logged for review. Expected values come from profiling the first landing batch (Dec 2026).

# COMMAND ----------

from datetime import datetime, timezone
from f1 import config as C

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")

s = f"{catalog}.{C.SILVER_SCHEMA}"
g = f"{catalog}.{C.GOLD_SCHEMA}"
log_table = C.table(catalog, C.OPS_SCHEMA, "dq_log")

# (name, severity, query returning one number, expected value)
CHECKS = [
    # keys
    ("circuits: null or duplicate circuit_id", "error",
     f"SELECT COUNT(*) - COUNT(DISTINCT circuit_id) + COUNT_IF(circuit_id IS NULL) FROM {s}.circuits", 0),
    ("races: duplicate season + round", "error",
     f"SELECT COUNT(*) - COUNT(DISTINCT season, round) FROM {s}.races", 0),
    ("session_results: null season or round", "error",
     f"SELECT COUNT_IF(season IS NULL OR round IS NULL) FROM {s}.session_results", 0),
    ("session_results: duplicate result_id", "error",
     f"SELECT COUNT(*) - COUNT(DISTINCT result_id) FROM {s}.session_results", 0),
    # referential integrity
    ("session_results -> races", "error",
     f"SELECT COUNT(*) FROM {s}.session_results r LEFT ANTI JOIN {s}.races USING (season, round)", 0),
    ("session_results -> drivers", "error",
     f"SELECT COUNT(*) FROM {s}.session_results r LEFT ANTI JOIN {s}.drivers USING (driver_id)", 0),
    ("session_results -> constructors", "error",
     f"SELECT COUNT(*) FROM {s}.session_results r LEFT ANTI JOIN {s}.constructors USING (constructor_id)", 0),
    ("races -> circuits", "error",
     f"SELECT COUNT(*) FROM {s}.races r LEFT ANTI JOIN {s}.circuits USING (circuit_id)", 0),
    # values
    ("session_results: negative points", "error",
     f"SELECT COUNT_IF(points < 0) FROM {s}.session_results", 0),
    ("gold points reconcile with silver", "error",
     f"SELECT ABS((SELECT SUM(total_points) FROM {g}.driver_season_standings) - (SELECT SUM(points) FROM {s}.session_results))", 0),
    # baselines from the first batch
    ("race entries (baseline)", "warn",
     f"SELECT COUNT_IF(session_type = 'RACE') FROM {s}.session_results", 25873),
    ("sprint entries (baseline)", "warn",
     f"SELECT COUNT_IF(session_type = 'SPRINT') FROM {s}.session_results", 480),
    ("2024 champion points: Verstappen 437 (official)", "warn",
     f"SELECT total_points FROM {g}.driver_season_standings WHERE season = 2024 AND season_rank = 1 AND driver_id = 'max_verstappen'", 437),
    # known gaps to review
    ("drivers missing DOB or nationality", "info",
     f"SELECT COUNT_IF(NOT has_full_profile) FROM {s}.drivers", 9),
    ("drivers sharing a full name (possible duplicate ids)", "info",
     f"SELECT COUNT(*) FROM (SELECT full_name FROM {s}.drivers GROUP BY full_name HAVING COUNT(*) > 1)", 1),
    ("races on calendar without results", "info",
     f"SELECT COUNT_IF(NOT has_results) FROM {g}.race_summary", 24),
]

# COMMAND ----------

run_ts = datetime.now(timezone.utc)
rows = []
for name, severity, query, expected in CHECKS:
    actual = spark.sql(query).first()[0]
    actual = float(actual) if actual is not None else None
    rows.append((run_ts, name, severity, actual, float(expected), actual == float(expected)))

results = spark.createDataFrame(
    rows, "run_ts timestamp, check_name string, severity string, actual double, expected double, passed boolean"
)
results.write.mode("append").saveAsTable(log_table)
display(results)

# COMMAND ----------

failed = [r for r in rows if r[2] == "error" and not r[5]]
if failed:
    raise Exception("Data quality errors: " + "; ".join(f"{r[1]} (got {r[3]})" for r in failed))
print(f"{len(rows)} checks run, no errors.")
