"""Bronze -> silver transformations.

Every function takes and returns a DataFrame and has no side effects, so the
logic can be unit-tested locally (see tests/) and reused by the notebooks.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def latest_per_key(df: DataFrame, keys: list, order_cols: list) -> DataFrame:
    """Keep one row per key: the first row when sorted by order_cols."""
    w = Window.partitionBy(*keys).orderBy(*order_cols)
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


# ---------------------------------------------------------------- reference data

def clean_circuits(bronze: DataFrame) -> DataFrame:
    """Drop rows with no circuitId (2 copies of villeneuve/losail) and duplicates (dijon, indianapolis)."""
    valid = bronze.filter(F.col("circuitId").isNotNull() & (F.trim("circuitId") != ""))
    return latest_per_key(valid, ["circuitId"], [F.col("_ingested_at").desc()]).select(
        F.col("circuitId").alias("circuit_id"),
        F.initcap("circuitName").alias("circuit_name"),
        F.initcap("locality").alias("locality"),
        F.col("country"),
        F.col("lat").cast("double").alias("latitude"),
        F.col("long").cast("double").alias("longitude"),
        F.col("url"),
    )


def clean_races(bronze: DataFrame) -> DataFrame:
    """One row per season + round (raw file repeats 5 races, British GP 2025 three times)."""
    typed = bronze.select(
        F.col("season").cast("int").alias("season"),
        F.col("round").cast("int").alias("round"),
        F.initcap("raceName").alias("race_name"),
        F.to_date("date").alias("race_date"),
        F.col("circuitId").alias("circuit_id"),
        F.col("url"),
        F.col("_ingested_at"),
    )
    return (
        latest_per_key(typed, ["season", "round"], [F.col("_ingested_at").desc()])
        .withColumn("race_id", F.col("season") * 100 + F.col("round"))
        .select("race_id", "season", "round", "race_name", "race_date", "circuit_id", "url")
    )


def clean_drivers(bronze: DataFrame) -> DataFrame:
    """Flatten the nested name, title-case text, flag drivers with missing profile fields."""
    deduped = latest_per_key(bronze, ["driverId"], [F.col("_ingested_at").desc()])
    given = F.initcap("name.givenName")
    family = F.initcap("name.familyName")
    return deduped.select(
        F.col("driverId").alias("driver_id"),
        given.alias("given_name"),
        family.alias("family_name"),
        F.concat_ws(" ", given, family).alias("full_name"),
        F.to_date("dateOfBirth").alias("date_of_birth"),
        F.initcap("nationality").alias("nationality"),
        F.col("url"),
        (F.col("dateOfBirth").isNotNull() & F.col("nationality").isNotNull()).alias("has_full_profile"),
    )


def clean_constructors(bronze: DataFrame) -> DataFrame:
    deduped = latest_per_key(bronze, ["constructorId"], [F.col("_ingested_at").desc()])
    return deduped.select(
        F.col("constructorId").alias("constructor_id"),
        F.col("name").alias("constructor_name"),
        F.initcap("nationality").alias("nationality"),
        F.col("url"),
    )


# ---------------------------------------------------------------- results fact

def standardise_session(bronze: DataFrame, session_type: str) -> DataFrame:
    """Rename and type one results feed (race or sprint) to the silver layout."""
    return bronze.select(
        F.col("season").cast("int").alias("season"),
        F.col("round").cast("int").alias("round"),
        F.to_date("date").alias("race_date"),
        F.col("raceName").alias("race_name_raw"),
        F.lit(session_type).alias("session_type"),
        F.col("driverId").alias("driver_id"),
        F.col("constructorId").alias("constructor_id"),
        F.col("number").cast("int").alias("car_number"),
        F.col("grid").cast("int").alias("grid"),
        F.col("position").cast("int").alias("position"),
        F.col("positionText").cast("string").alias("position_text"),
        F.col("laps").cast("int").alias("laps"),
        F.col("points").cast("decimal(6,2)").alias("points"),
        F.col("status"),
        F.col("_source_file"),
        F.col("_ingested_at"),
    )


def repair_race_keys(results: DataFrame, races: DataFrame) -> DataFrame:
    """Fill a missing season/round from silver races, matched on race date + race name.

    Fixes 11 rows of the 1960 Italian GP and 7 rows of the 2021 Sao Paulo sprint.
    """
    lookup = races.select(
        F.col("season").alias("_lk_season"),
        F.col("round").alias("_lk_round"),
        F.col("race_date").alias("_lk_date"),
        F.lower("race_name").alias("_lk_name"),
    ).dropDuplicates(["_lk_date", "_lk_name"])
    joined = results.join(
        lookup,
        (results.race_date == lookup._lk_date) & (F.lower(results.race_name_raw) == lookup._lk_name),
        "left",
    )
    return (
        joined.withColumn("key_repaired", F.col("season").isNull() | F.col("round").isNull())
        .withColumn("season", F.coalesce("season", "_lk_season"))
        .withColumn("round", F.coalesce("round", "_lk_round"))
        .drop("_lk_season", "_lk_round", "_lk_date", "_lk_name")
    )


def add_result_id(df: DataFrame) -> DataFrame:
    """Stable hash key for one entry. Position alone is not unique: 1950s shared drives."""
    parts = [
        F.col("season").cast("string"),
        F.col("round").cast("string"),
        F.col("session_type"),
        F.col("driver_id"),
        F.col("constructor_id"),
        F.coalesce(F.col("car_number"), F.lit(-1)).cast("string"),
        F.col("position").cast("string"),
    ]
    return df.withColumn("result_id", F.sha2(F.concat_ws("|", *parts), 256))


def add_result_flags(df: DataFrame) -> DataFrame:
    pt = F.col("position_text")
    classified = pt.rlike("^[0-9]+$")
    is_race = F.col("session_type") == "RACE"
    return (
        df.withColumn(
            "finish_status_group",
            F.when(classified, "Classified")
            .when(pt == "R", "Retired")
            .when(pt == "D", "Disqualified")
            .when(pt == "W", "Withdrawn")
            .otherwise("Not classified"),
        )
        .withColumn("is_classified", classified)
        .withColumn("is_win", is_race & (pt == "1"))
        .withColumn("is_podium", classified & (F.col("position") <= 3))
        .withColumn("is_pole", is_race & (F.col("grid") == 1))
        # grid 0 means a pit-lane start, so there is no grid slot to compare with.
        .withColumn(
            "positions_gained",
            F.when(classified & (F.col("grid") > 0), F.col("grid") - F.col("position")),
        )
    )


def build_session_results(results_bronze: DataFrame, sprints_bronze: DataFrame, races_silver: DataFrame) -> DataFrame:
    """Race + sprint results in one fact table: keys repaired, exact duplicates removed."""
    unioned = standardise_session(results_bronze, "RACE").unionByName(
        standardise_session(sprints_bronze, "SPRINT")
    )
    keyed = add_result_id(repair_race_keys(unioned, races_silver))
    # Repaired rows are copies of rows that already exist, so prefer the original.
    deduped = latest_per_key(
        keyed, ["result_id"], [F.col("key_repaired").asc(), F.col("_ingested_at").desc()]
    )
    return add_result_flags(deduped).select(
        "result_id", "season", "round", "session_type", "race_date",
        "driver_id", "constructor_id", "car_number", "grid", "position", "position_text",
        "finish_status_group", "is_classified", "is_win", "is_podium", "is_pole",
        "positions_gained", "laps", "points", "status", "key_repaired",
        "_source_file", "_ingested_at",
    )
