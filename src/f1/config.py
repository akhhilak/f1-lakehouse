"""Shared names and paths for the F1 lakehouse pipeline."""

RAW_SCHEMA = "f1_raw"
BRONZE_SCHEMA = "f1_bronze"
SILVER_SCHEMA = "f1_silver"
GOLD_SCHEMA = "f1_gold"
OPS_SCHEMA = "f1_ops"

LANDING_VOLUME = "landing"
CHECKPOINT_VOLUME = "checkpoints"

# Each landing source: Auto Loader format, sub-folder under the landing volume,
# a file-name glob, and any extra reader options.
SOURCES = {
    "circuits": {"format": "csv", "folder": "", "glob": "circuits.csv", "options": {"header": "true"}},
    "races": {"format": "csv", "folder": "", "glob": "races.csv", "options": {"header": "true"}},
    "drivers": {"format": "json", "folder": "", "glob": "drivers.json", "options": {}},
    "constructors": {"format": "json", "folder": "", "glob": "constructors.json", "options": {}},
    "results": {"format": "json", "folder": "results", "glob": "results_*.json", "options": {}},
    # Sprint files are pretty-printed JSON arrays, not one object per line.
    "sprints": {"format": "json", "folder": "sprints", "glob": "sprints_*.json", "options": {"multiLine": "true"}},
}


def landing_path(catalog: str) -> str:
    return f"/Volumes/{catalog}/{RAW_SCHEMA}/{LANDING_VOLUME}"


def checkpoint_path(catalog: str) -> str:
    return f"/Volumes/{catalog}/{RAW_SCHEMA}/{CHECKPOINT_VOLUME}"


def table(catalog: str, schema: str, name: str) -> str:
    return f"{catalog}.{schema}.{name}"
