# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold reporting tables
# MAGIC | Table | Grain | Use |
# MAGIC |---|---|---|
# MAGIC | `driver_season_standings` | driver × season | Points, wins, podiums, poles, rank |
# MAGIC | `constructor_season_standings` | team × season | Same, for teams |
# MAGIC | `circuit_summary` | circuit | Races held, pole-to-win rate, most wins |
# MAGIC | `race_summary` | race | Calendar with winner, sprint flag, `has_results` |
# MAGIC
# MAGIC **Note:** points are the sum of points scored. Before 1991 only a driver's best results counted, and pre-1958 points were split for shared drives, so older totals can differ from the official tables. From 1991 they match (2024: Verstappen 437, McLaren 666).

# COMMAND ----------

from f1 import config as C

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")

s = f"{catalog}.{C.SILVER_SCHEMA}"
g = f"{catalog}.{C.GOLD_SCHEMA}"

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {g}.driver_season_standings
COMMENT 'One row per driver per season. Points are the sum scored (race + sprint).'
AS
WITH agg AS (
  SELECT r.season, r.driver_id,
         COUNT_IF(r.session_type = 'RACE')                                 AS race_entries,
         COUNT_IF(r.is_win)                                                AS wins,
         COUNT_IF(r.session_type = 'RACE' AND r.is_podium)                 AS podiums,
         COUNT_IF(r.is_pole)                                               AS poles,
         COUNT_IF(r.session_type = 'RACE' AND r.finish_status_group = 'Retired') AS retirements,
         SUM(CASE WHEN r.session_type = 'RACE'   THEN r.points ELSE 0 END) AS race_points,
         SUM(CASE WHEN r.session_type = 'SPRINT' THEN r.points ELSE 0 END) AS sprint_points,
         SUM(r.points)                                                     AS total_points,
         CONCAT_WS(', ', ARRAY_SORT(COLLECT_SET(c.constructor_name)))      AS teams
  FROM {s}.session_results r
  LEFT JOIN {s}.constructors c USING (constructor_id)
  GROUP BY r.season, r.driver_id
)
SELECT RANK() OVER (PARTITION BY a.season ORDER BY a.total_points DESC, a.wins DESC) AS season_rank,
       a.season, a.driver_id, d.full_name AS driver_name, d.nationality, a.teams,
       a.race_entries, a.wins, a.podiums, a.poles, a.retirements,
       a.race_points, a.sprint_points, a.total_points
FROM agg a
LEFT JOIN {s}.drivers d USING (driver_id)
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {g}.constructor_season_standings
COMMENT 'One row per constructor per season. Points are the sum scored by all its cars (race + sprint).'
AS
WITH agg AS (
  SELECT season, constructor_id,
         COUNT_IF(is_win)                                       AS wins,
         COUNT_IF(session_type = 'RACE' AND is_podium)          AS podiums,
         COUNT_IF(is_pole)                                      AS poles,
         COUNT(DISTINCT driver_id)                              AS drivers_used,
         SUM(points)                                            AS total_points
  FROM {s}.session_results
  GROUP BY season, constructor_id
)
SELECT RANK() OVER (PARTITION BY a.season ORDER BY a.total_points DESC, a.wins DESC) AS season_rank,
       a.season, a.constructor_id, c.constructor_name, c.nationality,
       a.drivers_used, a.wins, a.podiums, a.poles, a.total_points
FROM agg a
LEFT JOIN {s}.constructors c USING (constructor_id)
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {g}.circuit_summary
COMMENT 'One row per circuit that has hosted a race with results.'
AS
WITH race_rows AS (
  SELECT r.*, ra.circuit_id
  FROM {s}.session_results r
  JOIN {s}.races ra USING (season, round)
  WHERE r.session_type = 'RACE'
),
driver_wins AS (
  SELECT circuit_id, driver_id, COUNT_IF(is_win) AS wins
  FROM race_rows GROUP BY circuit_id, driver_id
),
top_driver AS (
  SELECT circuit_id, MAX_BY(driver_id, wins) AS top_driver_id, MAX(wins) AS top_driver_wins
  FROM driver_wins GROUP BY circuit_id
),
stats AS (
  SELECT circuit_id,
         COUNT(DISTINCT season, round)  AS races_held,
         MIN(season)                    AS first_season,
         MAX(season)                    AS last_season,
         COUNT_IF(is_win AND grid = 1)  AS wins_from_pole
  FROM race_rows GROUP BY circuit_id
)
SELECT c.circuit_id, c.circuit_name, c.locality, c.country, c.latitude, c.longitude,
       st.races_held, st.first_season, st.last_season,
       ROUND(100 * st.wins_from_pole / st.races_held, 1) AS pole_to_win_pct,
       d.full_name AS most_wins_driver, t.top_driver_wins AS most_wins
FROM stats st
JOIN {s}.circuits c USING (circuit_id)
JOIN top_driver t USING (circuit_id)
LEFT JOIN {s}.drivers d ON d.driver_id = t.top_driver_id
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {g}.race_summary
COMMENT 'One row per race on the calendar, with winner. has_results is false for races not yet loaded.'
AS
WITH sessions AS (
  SELECT season, round,
         COUNT_IF(session_type = 'RACE') > 0   AS has_results,
         COUNT_IF(session_type = 'SPRINT') > 0 AS has_sprint
  FROM {s}.session_results GROUP BY season, round
),
winners AS (
  SELECT r.season, r.round,
         CONCAT_WS(' / ', ARRAY_SORT(COLLECT_LIST(d.full_name)))       AS winner,
         CONCAT_WS(' / ', ARRAY_SORT(COLLECT_SET(c.constructor_name))) AS winning_team
  FROM {s}.session_results r
  JOIN {s}.drivers d USING (driver_id)
  JOIN {s}.constructors c USING (constructor_id)
  WHERE r.is_win
  GROUP BY r.season, r.round
)
SELECT ra.race_id, ra.season, ra.round, ra.race_name, ra.race_date,
       ci.circuit_name, ci.country,
       COALESCE(se.has_results, false) AS has_results,
       COALESCE(se.has_sprint, false)  AS has_sprint,
       w.winner, w.winning_team
FROM {s}.races ra
LEFT JOIN {s}.circuits ci USING (circuit_id)
LEFT JOIN sessions se USING (season, round)
LEFT JOIN winners w USING (season, round)
""")

# COMMAND ----------

display(spark.sql(f"""
  SELECT season, driver_name, teams, wins, total_points
  FROM {g}.driver_season_standings
  WHERE season_rank = 1 AND season >= 2015
  ORDER BY season DESC
"""))
