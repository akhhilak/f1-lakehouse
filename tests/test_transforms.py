"""Unit tests for src/f1/transforms.py. Needs Java 17+ and `pip install -r requirements-dev.txt`.

Run from the project root:  pytest -q
"""
import datetime as dt
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from f1 import transforms as T  # noqa: E402

TS = dt.datetime(2026, 12, 13)


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[1]").appName("f1-tests").getOrCreate()


def result_row(season, rnd, driver, position, points=0.0, number=1, text=None, grid=1):
    return {
        "season": season, "round": rnd, "date": "1960-09-04", "raceName": "italian grand prix",
        "driverId": driver, "constructorId": "ferrari", "number": number, "grid": grid,
        "position": position, "positionText": text or str(position), "laps": 50,
        "points": points, "status": "Finished", "_source_file": "f", "_ingested_at": TS,
    }


RESULT_SCHEMA = (
    "season long, round long, date string, raceName string, driverId string, constructorId string, "
    "number long, grid long, position long, positionText string, laps long, points double, "
    "status string, _source_file string, _ingested_at timestamp"
)


def races_df(spark):
    return spark.createDataFrame(
        [(1960, 9, "Italian Grand Prix", dt.date(1960, 9, 4))],
        "season int, round int, race_name string, race_date date",
    )


def test_clean_circuits_drops_blank_and_duplicate_ids(spark):
    rows = [
        ("monza", "autodromo nazionale di monza", "monza", "Italy", "45.6", "9.28", "u", TS),
        ("monza", "autodromo nazionale di monza", "monza", "Italy", "45.6", "9.28", "u", TS),
        (None, "circuit gilles villeneuve", "montreal", "Canada", "45.5", "-73.5", "u", TS),
    ]
    df = spark.createDataFrame(
        rows, "circuitId string, circuitName string, locality string, country string, lat string, long string, url string, _ingested_at timestamp"
    )
    out = T.clean_circuits(df).collect()
    assert len(out) == 1
    assert out[0].circuit_name == "Autodromo Nazionale Di Monza"
    assert out[0].latitude == 45.6


def test_missing_keys_are_repaired_and_copies_removed(spark):
    rows = [
        result_row(1960, 9, "phil_hill", 1, 8.0),
        result_row(None, None, "phil_hill", 1, 8.0),  # same entry, keys lost
        result_row(1960, None, "ginther", 2, 6.0),    # only copy, round lost
    ]
    results = spark.createDataFrame(rows, RESULT_SCHEMA)
    sprints = spark.createDataFrame([], RESULT_SCHEMA)
    out = {r.driver_id: r for r in T.build_session_results(results, sprints, races_df(spark)).collect()}

    assert len(out) == 2
    assert out["phil_hill"].key_repaired is False      # original kept over repaired copy
    assert (out["ginther"].season, out["ginther"].round) == (1960, 9)
    assert out["ginther"].key_repaired is True


def test_shared_drive_with_same_position_is_kept(spark):
    rows = [result_row(1960, 9, "fangio", 1, 4.0, number=2), result_row(1960, 9, "musso", 1, 4.0, number=2)]
    out = T.build_session_results(
        spark.createDataFrame(rows, RESULT_SCHEMA), spark.createDataFrame([], RESULT_SCHEMA), races_df(spark)
    )
    assert out.count() == 2


def test_result_flags(spark):
    rows = [
        result_row(1960, 9, "winner", 1, 8.0, grid=1),
        result_row(1960, 9, "retired", 9, 0.0, text="R", grid=3),
        result_row(1960, 9, "pitlane", 3, 4.0, grid=0),
    ]
    out = {
        r.driver_id: r
        for r in T.build_session_results(
            spark.createDataFrame(rows, RESULT_SCHEMA), spark.createDataFrame([], RESULT_SCHEMA), races_df(spark)
        ).collect()
    }
    assert out["winner"].is_win and out["winner"].is_pole and out["winner"].is_podium
    assert out["retired"].finish_status_group == "Retired" and not out["retired"].is_podium
    assert out["retired"].positions_gained is None
    assert out["pitlane"].is_podium and out["pitlane"].positions_gained is None


def test_sprint_win_is_not_a_race_win(spark):
    sprint = spark.createDataFrame([result_row(1960, 9, "sprinter", 1, 8.0)], RESULT_SCHEMA)
    out = T.build_session_results(spark.createDataFrame([], RESULT_SCHEMA), sprint, races_df(spark)).first()
    assert out.session_type == "SPRINT"
    assert out.is_win is False and out.is_pole is False and out.is_podium is True
