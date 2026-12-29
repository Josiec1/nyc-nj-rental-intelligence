import json
import shutil
import sys
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
if shutil.which("java") is None:
    pytest.skip("Spark needs Java", allow_module_level=True)

sys.path.append(str(Path(__file__).parents[1] / "spark"))

import clean_crime as job  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402


def square(code, west):
    ring = [[west, 40.7], [west + 0.1, 40.7], [west + 0.1, 40.8], [west, 40.8], [west, 40.7]]
    return {
        "type": "Feature",
        "properties": {"nta2020": code},
        "geometry": {"type": "Polygon", "coordinates": [ring]},
    }


FEATURES = [square("BK01", -74.0), square("QN01", -73.9)]  # two areas side by side


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.ui.enabled", False)
        .getOrCreate()
    )
    yield session
    session.stop()


def raw(spark, *rows):
    base = dict.fromkeys(job.RAW_COLUMNS) | {
        "cmplnt_num": "1",
        "rpt_dt": "2026-01-05T00:00:00.000",
        "cmplnt_fr_dt": "2026-01-04T00:00:00.000",
        "boro_nm": "BROOKLYN",
        "law_cat_cd": "FELONY",
        "latitude": "40.75",
        "longitude": "-73.95",
    }
    schema = ", ".join(f"{c} string" for c in job.RAW_COLUMNS)
    return spark.createDataFrame([tuple((base | r).values()) for r in rows], schema)


def test_placeholders_and_typing_errors_become_null(spark):
    rows = job.clean(
        raw(
            spark,
            {"boro_nm": "(null)", "cmplnt_fr_dt": "1016-01-04T00:00:00.000"},
            {"addr_pct_cd": "abc", "cmplnt_fr_dt": "2026-02-01T00:00:00.000"},
            {"latitude": "0", "longitude": "0"},
        )
    ).collect()
    assert rows[0]["borough"] is None
    assert [r["occurred_date"] is None for r in rows] == [True, True, False]
    assert rows[1]["precinct"] is None
    assert (rows[2]["latitude"], rows[2]["longitude"]) == (None, None)


def test_deduplicate_keeps_the_latest_report(spark):
    df = job.clean(raw(spark, {}, {"rpt_dt": "2026-03-01T00:00:00.000"}, {"cmplnt_num": "2"}))
    kept = {r["complaint_id"]: str(r["report_date"]) for r in job.deduplicate(df).collect()}
    assert kept == {"1": "2026-03-01", "2": "2026-01-05"}


def test_points_get_the_right_neighborhood(spark):
    df = job.clean(
        raw(
            spark,
            {"cmplnt_num": "inside first"},
            {"cmplnt_num": "same place"},
            {"cmplnt_num": "inside second", "longitude": "-73.85"},
            {"cmplnt_num": "on the border", "longitude": "-73.9"},
            {"cmplnt_num": "outside", "latitude": "40.95"},
            {"cmplnt_num": "unknown", "latitude": None, "longitude": None},
        )
    )
    rows = job.add_neighborhood(df, FEATURES).collect()
    assert {r["complaint_id"]: r["nta_code"] for r in rows} == {
        "inside first": "BK01",
        "same place": "BK01",
        "inside second": "QN01",
        "on the border": "BK01",
        "outside": None,
        "unknown": None,
    }
    assert len(rows) == 6  # the join neither loses nor repeats rows


def test_whole_job(spark, tmp_path):
    data = raw(
        spark,
        {},
        {},
        {"cmplnt_num": "2", "law_cat_cd": "VIOLATION", "prem_typ_desc": "RESIDENCE-HOUSE"},
        {"cmplnt_num": "3", "prem_typ_desc": "RESIDENCE - APT. HOUSE"},
    )
    data.write.parquet(str(tmp_path / "raw" / "report_month=2026-01"))
    boundaries = tmp_path / "nta.geojson"
    boundaries.write_text(json.dumps({"features": FEATURES}))

    metrics = job.run(spark, str(tmp_path / "raw"), str(boundaries), str(tmp_path / "out"))

    assert metrics["rows_read"] == 4
    assert metrics["duplicates_removed"] == 1
    assert metrics["rows_in_neighborhood_counts"] == 3
    counts = spark.read.parquet(str(tmp_path / "out" / "by_neighborhood")).collect()
    assert len(counts) == 1
    assert (counts[0]["felonies"], counts[0]["violations"], counts[0]["total"]) == (2, 1, 3)
    assert counts[0]["home_felonies"] == 1
