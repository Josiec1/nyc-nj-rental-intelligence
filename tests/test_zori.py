from datetime import date

import pyarrow.parquet as pq
import pytest

from include import zori

# ruff: noqa: E501
CSV = """RegionID,SizeRank,RegionName,RegionType,StateName,State,City,Metro,CountyName,2026-10-31,2026-11-30
1,1,11201,zip,NY,NY,New York,"New York-Newark-Jersey City, NY-NJ-PA",Kings County,4000.5,4010.0
2,2,07030,zip,NJ,NJ,Hoboken,"New York-Newark-Jersey City, NY-NJ-PA",Hudson County,,3900.0
3,3,14201,zip,NY,NY,Buffalo,"Buffalo-Cheektowaga, NY",Erie County,1400.0,1410.0
4,4,90210,zip,CA,CA,Beverly Hills,"Los Angeles-Long Beach-Anaheim, CA",Los Angeles County,7000.0,7100.0
"""


@pytest.fixture
def csv_path(tmp_path):
    path = tmp_path / "zori.csv"
    path.write_text(CSV)
    return path


def test_keeps_only_nyc_and_nj(csv_path):
    assert set(zori.transform(csv_path)["zip_code"]) == {"11201", "07030"}


def test_keeps_leading_zero_in_nj_zips(csv_path):
    assert "07030" in set(zori.transform(csv_path)["zip_code"])


def test_one_row_per_zip_per_month_without_blanks(csv_path):
    df = zori.transform(csv_path)
    assert len(df) == 3  # Hoboken has no October value
    assert not df.duplicated(["zip_code", "month"]).any()


def test_snapshot_is_latest_month(csv_path):
    assert zori.snapshot_month(csv_path) == "2026-11"


def test_validate_accepts_good_data(csv_path):
    zori.validate(zori.transform(csv_path))


def test_validate_rejects_duplicates(csv_path):
    df = zori.transform(csv_path)
    df.loc[1] = df.loc[2]
    with pytest.raises(ValueError, match="duplicate"):
        zori.validate(df)


def test_validate_rejects_missing_state(csv_path):
    df = zori.transform(csv_path)
    with pytest.raises(ValueError, match="NJ"):
        zori.validate(df[df["state"] == "NY"])


def test_layout_change_fails_loudly(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("RegionName,State\n11201,NY\n")
    with pytest.raises(ValueError):
        zori.transform(path)
    with pytest.raises(ValueError):
        zori.snapshot_month(path)


def test_parquet_types(csv_path, tmp_path):
    out = zori.write_parquet(zori.transform(csv_path), tmp_path / "out.parquet")
    table = pq.read_table(out)
    assert table.schema.equals(zori.SCHEMA, check_metadata=False)
    assert table["month"][0].as_py() == date(2026, 11, 30)
