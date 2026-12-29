"""NYC neighborhoods: 2020 Neighborhood Tabulation Areas (NTAs) from NYC Open Data."""

import json

import pandas as pd

from include import nypd

NTA_DATASET = "9nt8-h7nd"
TRACT_DATASET = "hm78-6dwm"  # which census tract belongs to which NTA


def fetch(s) -> tuple[dict, list[dict]]:
    limit = {"$limit": 5_000}
    ntas = nypd._get(s, NTA_DATASET, "geojson", limit).json()
    tracts = nypd._get(s, TRACT_DATASET, "json", limit).json()
    return ntas, tracts


def neighborhoods(ntas: dict) -> pd.DataFrame:
    rows = [f["properties"] for f in ntas["features"]]
    df = pd.DataFrame(rows).rename(
        columns={"nta2020": "nta_code", "ntaname": "nta_name", "boroname": "borough"}
    )
    # Type 0 is residential. The others are parks, airports, cemeteries and similar.
    df["is_residential"] = df["ntatype"].astype(str) == "0"
    return df[["nta_code", "nta_name", "borough", "is_residential"]].sort_values("nta_code")


def tract_to_nta(tracts: list[dict]) -> pd.DataFrame:
    df = pd.DataFrame(tracts)
    code = "ntacode" if "ntacode" in df.columns else "nta2020"
    return df.rename(columns={code: "nta_code"})[["geoid", "nta_code"]].sort_values("geoid")


def validate(areas: pd.DataFrame, tracts: pd.DataFrame) -> None:
    problems = []
    if len(areas) != 262 or areas["nta_code"].duplicated().any():
        problems.append(f"expected 262 different neighborhoods, got {len(areas)}")
    if len(tracts) < 2_300 or tracts["geoid"].duplicated().any():
        problems.append(f"expected about 2,327 different tracts, got {len(tracts)}")
    if unknown := set(tracts["nta_code"]) - set(areas["nta_code"]):
        problems.append(f"tracts point to unknown neighborhoods: {sorted(unknown)[:5]}")
    if problems:
        raise ValueError("Validation failed: " + "; ".join(problems))


def to_json(data) -> bytes:
    return json.dumps(data).encode()
