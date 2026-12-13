# F1 Lakehouse on Databricks

A medallion (bronze → silver → gold) pipeline for 75 years of Formula 1 results (1950–2025), built on Databricks Free Edition with Unity Catalog, Auto Loader, Delta Lake and a Lakeflow job, all deployed as a Databricks Asset Bundle.

```mermaid
flowchart LR
    L["Volume: f1_raw.landing<br/>CSV · JSON lines · JSON arrays"] -->|Auto Loader<br/>availableNow| B["f1_bronze<br/>6 raw Delta tables<br/>+ source file, load time"]
    B -->|clean, type, dedupe| SR["f1_silver<br/>circuits · races<br/>drivers · constructors"]
    B -->|repair keys, dedupe,<br/>MERGE upsert| SF["f1_silver<br/>session_results"]
    SR --> SF
    SF --> G["f1_gold<br/>driver & constructor standings<br/>circuit_summary · race_summary"]
    SR --> G
    G --> DQ["05 data quality<br/>f1_ops.dq_log"]
    G --> D["AI/BI dashboard<br/>F1 Overview"]
    E["events/*.flag"] -.->|file arrival trigger| J(("Lakeflow job"))
```

## Data issues found and fixed

| Source | Issue | Fix |
|---|---|---|
| circuits.csv | 2 rows with blank `circuitId` (copies of Villeneuve and Losail); Dijon and Indianapolis listed twice | Drop blank keys, one row per circuit (82 → 78) |
| races.csv | 5 races repeated, 2025 British GP three times; 24 races in 2026 with no results yet | One row per season + round (1,178 → 1,173); `has_results` flag |
| results/*.json | 1960 Italian GP: 11 rows with no `season`/`round`; 1960 US GP fully duplicated (23 rows) | Keys filled from races by date + name, then duplicates removed (25,907 → 25,873) |
| sprints/*.json | Pretty-printed JSON arrays, unlike results; 2021 São Paulo sprint has 7 keyless and 13 repeated rows | `multiLine` read; same repair and dedupe (500 → 480) |
| drivers.json | Nested `name`; lowercase text; 9 drivers missing DOB/nationality; Arvid Lindblad under two ids | Flattened, title-cased, `has_full_profile` flag; duplicate flagged by DQ |
| all | Finishing position repeats in one race (1950s shared drives) | Key is a hash of season, round, session, driver, team, car number and position |

## Checks against known results

From 1991 the gold standings match the official championship tables:

| Season | Driver champion (points) | Constructor champion (points) |
|---|---|---|
| 2025 | Norris 423 | McLaren 833 |
| 2024 | Verstappen 437 | McLaren 666 |
| 2021 | Verstappen 395.5 | Mercedes 613.5 |

Before 1991 the totals are points scored, not official: only a driver's best results counted then. `05_data_quality` also checks keys, referential integrity, reconciles gold with silver and fails the job on any error.

## Dashboard

`src/dashboards/f1_overview.lvdash.json` is an AI/BI dashboard deployed with the bundle, running on the Serverless Starter Warehouse:

* **Season**: season picker (default 2025), races run, sprints, different winners, top driver's points, driver and constructor standings, race calendar with winners.
* **All time**: map of every circuit sized by races held, most career wins for drivers and teams, and a by-decade trend: retirements fell from about 50% of entries (1980s) to 11% (2020s) while wins from pole rose from 28% to 55%.

## Layout

```
databricks.yml                  bundle definition (catalog variable, dev target)
resources/f1_pipeline.job.yml   6-task serverless job with a file arrival trigger
resources/f1_overview.dashboard.yml   dashboard resource (warehouse looked up by name)
src/dashboards/                 AI/BI dashboard definition
src/f1/config.py                schema names, volume paths, source definitions
src/f1/transforms.py            bronze → silver logic as pure DataFrame functions
src/00_setup.py … 05_data_quality.py   job notebooks
tests/test_transforms.py        pytest unit tests for transforms
```

## Run it

**Free Edition with the Databricks CLI**

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com
databricks bundle deploy
databricks bundle run f1_pipeline --only setup        # creates schemas and volumes
databricks fs cp -r /path/to/landing dbfs:/Volumes/workspace/f1_raw/landing --overwrite
databricks bundle run f1_pipeline                     # bronze → silver → gold → DQ
```

**Without the CLI:** push this repo to GitHub and add it as a Git folder in the workspace, run `src/00_setup`, upload the landing files to the `workspace.f1_raw.landing` volume (Catalog → volume → Upload), then run the notebooks 01–05 in order.

**Unit tests** (needs Java 17+):

```bash
pip install -r requirements-dev.txt && pytest -q
```

## Design choices

* **Auto Loader with `availableNow`**: incremental file pickup with exactly-once checkpoints, on serverless, without an always-on stream.
* **Bronze keeps everything**: no filtering, plus `_source_file`, `_ingested_at` and `_rescued_data`, so any silver fix can be traced back to its file.
* **Logic outside notebooks**: transforms are plain functions in `src/f1`, so they are unit-tested and reused.
* **MERGE for the fact table**: re-running the job never duplicates rows; changed results (e.g. a later penalty) update in place.
* **No partitioning**: 26k rows. Partitioning would only create small files.
* **DQ as data**: every check result is logged to a Delta table, so quality can be trended in a dashboard.
