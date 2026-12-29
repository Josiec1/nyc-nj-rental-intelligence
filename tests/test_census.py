from datetime import date

import pytest

from include import census

HEADER = ["NAME", *census.VARIABLES, "state", "county"]
RESPONSES = {
    "nyc_tracts_061": [
        [*HEADER, "tract"],
        ["Census Tract 1", "5000", "90000", "2500", "2000", "1500", "36", "061", "000100"],
        ["Census Tract 2", "0", "-666666666", "-666666666", "0", "0", "36", "061", "000200"],
    ],
    "nj_municipalities": [
        [*HEADER, "county subdivision"],
        ["Hoboken city", "58000", "170000", "3000", "26000", "18000", "34", "017", "32250"],
        ["County subdivisions not defined", "0", None, None, "0", "0", "34", "025", "00000"],
    ],
}


def test_geoid_joins_state_county_and_area():
    df = census.transform(RESPONSES)
    assert list(df["geoid"]) == ["36061000100", "36061000200", "3401732250"]


def test_missing_codes_become_null_not_negative_income():
    df = census.transform(RESPONSES)
    assert df["median_household_income"].isna().tolist() == [False, True, False]


def test_validate_rejects_incomplete_data():
    with pytest.raises(ValueError, match="NYC tracts"):
        census.validate(census.transform(RESPONSES))


def test_latest_year_skips_unpublished(monkeypatch):
    monkeypatch.setattr(
        census, "_get", lambda s, year, params: None if year > 2024 else [["NAME"], ["US"]]
    )
    assert census.latest_year(None, date(2026, 12, 28)) == 2024


def test_errors_never_contain_the_key(monkeypatch):
    monkeypatch.setenv("CENSUS_API_KEY", "secret123")
    monkeypatch.setenv("CENSUS_API_URL", "http://127.0.0.1:9")
    import requests

    with pytest.raises(RuntimeError) as error:
        census._get(requests.Session(), 2024, {})
    assert "secret123" not in str(error.value)
