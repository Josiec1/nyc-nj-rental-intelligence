"""Extract and transform logic for Census ACS 5-year estimates."""

import os
from datetime import date

import pandas as pd
import requests

from include.http import session

BASE_URL = "https://api.census.gov/data"

VARIABLES = {
    "B01003_001E": "population",
    "B19013_001E": "median_household_income",
    "B25064_001E": "median_gross_rent",
    "B25003_001E": "occupied_homes",
    "B25003_003E": "renter_homes",
}

# The five NYC counties: Bronx, Brooklyn, Manhattan, Queens, Staten Island
NYC_COUNTIES = ["005", "047", "061", "081", "085"]


def _get(s, year: int, params: dict) -> list[list] | None:
    """Return the rows, or None when that year is not published yet."""
    base = os.environ.get("CENSUS_API_URL", BASE_URL)
    params = params | {"key": os.environ["CENSUS_API_KEY"]}
    try:
        response = s.get(f"{base}/{year}/acs/acs5", params=params, timeout=120)
        if response.status_code == 404:
            return None
        status = response.status_code
        if response.ok:
            return response.json()
    except requests.JSONDecodeError:
        raise RuntimeError(f"Census {year}: the answer is not JSON. Is the key valid?") from None
    except requests.RequestException as e:
        # The full error text contains the URL, and so the key: keep it out of the logs.
        raise RuntimeError(f"Census {year}: {type(e).__name__}") from None
    raise RuntimeError(f"Census {year}: HTTP {status}")


def latest_year(s, today: date) -> int:
    """Newest published year. Data for year N comes out around the start of N + 2."""
    for year in range(today.year - 1, today.year - 5, -1):
        if _get(s, year, {"get": "NAME", "for": "us:1"}):
            return year
    raise RuntimeError("No recent ACS 5-year data found")


def fetch(s, year: int) -> dict[str, list[list]]:
    """NYC by census tract, NJ by municipality (called county subdivision)."""
    variables = ",".join(["NAME", *VARIABLES])
    responses = {}
    for county in NYC_COUNTIES:
        params = {"get": variables, "for": "tract:*", "in": f"state:36 county:{county}"}
        responses[f"nyc_tracts_{county}"] = _get(s, year, params)
    params = {"get": variables, "for": "county subdivision:*", "in": "state:34"}
    responses["nj_municipalities"] = _get(s, year, params)
    if empty := [name for name, rows in responses.items() if not rows]:
        raise RuntimeError(f"Census {year}: no data for {empty}")
    return responses


def transform(responses: dict[str, list[list]]) -> pd.DataFrame:
    frames = []
    for name, rows in responses.items():
        df = pd.DataFrame(rows[1:], columns=rows[0])  # the first row holds the column names
        is_nyc = name.startswith("nyc")
        df["area_type"] = "nyc_tract" if is_nyc else "nj_municipality"
        last = df["tract"] if is_nyc else df["county subdivision"]
        df["geoid"] = df["state"] + df["county"] + last
        frames.append(df)

    df = pd.concat(frames, ignore_index=True).rename(columns=VARIABLES | {"NAME": "name"})
    for column in VARIABLES.values():
        values = pd.to_numeric(df[column])
        # Census uses large negative codes such as -666666666 for "no estimate"
        df[column] = values.where(values >= 0).astype("Int64")
    # Drop placeholder rows such as "County subdivisions not defined" (open water)
    df = df[~df["name"].str.contains("not defined")]
    return df[["geoid", "area_type", "name", *VARIABLES.values()]].reset_index(drop=True)


def validate(df: pd.DataFrame) -> None:
    problems = []
    counts = df["area_type"].value_counts()
    if counts.get("nyc_tract", 0) < 2_000:
        problems.append("fewer than 2,000 NYC tracts")
    if counts.get("nj_municipality", 0) < 500:
        problems.append("fewer than 500 NJ municipalities")
    if df["geoid"].duplicated().any():
        problems.append("duplicate geoid")
    if df["population"].isna().any():
        problems.append("missing population")
    if problems:
        raise ValueError("Validation failed: " + "; ".join(problems))


def api_session():
    return session()
