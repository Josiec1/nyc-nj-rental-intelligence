"""Which ZIP codes overlap which census tract (NYC) or municipality (NJ).

Rents come per ZIP code, but the scores are per neighborhood and town, and the borders do
not match. The Census Bureau publishes the overlap of every pair as a land area, which
later serves as the weight. (The Census version of a ZIP code is called a ZCTA.)
"""

import os
from io import StringIO

import pandas as pd

BASE_URL = "https://www2.census.gov/geo/docs/maps-data/data/rel2020/zcta520"
NYC_COUNTIES = ("36005", "36047", "36061", "36081", "36085")
FILES = {
    # area type: (file, name of the area column, geoid prefixes to keep)
    "nyc_tract": ("tab20_zcta520_tract20_natl.txt", "GEOID_TRACT_20", NYC_COUNTIES),
    "nj_municipality": ("tab20_zcta520_cousub20_natl.txt", "GEOID_COUSUB_20", ("34",)),
}


def parse(text: str, area_type: str) -> pd.DataFrame:
    _, area_column, prefixes = FILES[area_type]
    df = pd.read_csv(StringIO(text.lstrip("\ufeff")), sep="|", dtype=str)
    df = df.rename(
        columns={
            "GEOID_ZCTA5_20": "zip_code",
            area_column: "geoid",
            "AREALAND_PART": "overlap_land_m2",
        }
    )[["zip_code", "geoid", "overlap_land_m2"]]
    # Rows without a ZIP code are land that no ZIP code covers, such as large parks
    df = df[df["geoid"].fillna("").str.startswith(prefixes) & df["zip_code"].notna()]
    df["overlap_land_m2"] = df["overlap_land_m2"].astype("int64")
    df = df[df["overlap_land_m2"] > 0]
    df.insert(2, "area_type", area_type)
    return df.reset_index(drop=True)


def fetch(s, area_type: str) -> pd.DataFrame:
    base = os.environ.get("CENSUS_FILES_URL", BASE_URL)
    response = s.get(f"{base}/{FILES[area_type][0]}", timeout=300)
    response.raise_for_status()
    response.encoding = "utf-8"
    return parse(response.text, area_type)


def validate(df: pd.DataFrame) -> None:
    areas = df.groupby("area_type")["geoid"].nunique()
    problems = []
    if areas.get("nyc_tract", 0) < 2_200:
        problems.append("fewer than 2,200 NYC tracts")
    if areas.get("nj_municipality", 0) < 550:
        problems.append("fewer than 550 NJ municipalities")
    if df.duplicated(["zip_code", "geoid"]).any():
        problems.append("a ZIP code and area pair is repeated")
    if problems:
        raise ValueError("Validation failed: " + "; ".join(problems))
