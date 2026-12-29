"""Extract and transform logic for the New Jersey Uniform Crime Report (UCR).

The State Police publishes one Excel file per year: one sheet per county, a few
rows per police agency. Two things need care:

* Agencies are not towns. Sheriffs, campus police and the State Police are listed
  next to town police, and there is no Census code to join on.
* Some agencies report only part of the year, so a low count can mean missing
  reports. `months_reported` keeps that visible.
"""

import os
import re
from pathlib import Path

import openpyxl
import pandas as pd
import requests

URLS = {
    2020: "https://www.nj.gov/njsp/ucr/pdf/current/2020_Uniform_Crime_Report.xlsx",
    2021: "https://www.nj.gov/njsp/ucr/pdf/current/20241101_2021_Uniform_Crime_Report.xlsx",
    2022: "https://www.nj.gov/njsp/ucr/pdf/current/20241101_2022_Uniform_Crime_Report.xlsx",
    2023: "https://www.nj.gov/njsp/ucr/pdf/current/20250416_2023_Uniform_Crime_Report.xlsx",
    2024: (
        "https://njsp.njoag.gov/wp/wp-content/uploads/2026/02/"
        "2024-AGENCY-GROUPS-OFFENSE-SUMMARY-REPORT.xlsx"
    ),
}

OFFENSES = [
    "murder",
    "rape",
    "robbery",
    "aggravated_assault",
    "burglary",
    "larceny",
    "auto_theft",
]
COUNTS = [*OFFENSES, "total"]

TOWN_TYPES = {
    "CITY": "city",
    "BORO": "borough",
    "BOROUGH": "borough",
    "TWP": "township",
    "TWSP": "township",
    "TOWNSHIP": "township",
    "TOWN": "town",
    "VILLAGE": "village",
}

# Agencies whose name differs from the official town name, or fits two towns
ALIASES = {
    ("ATLANTIC", "MARGATE"): "MARGATE CITY",
    ("ATLANTIC", "VENTNOR"): "VENTNOR CITY",
    ("ESSEX", "ORANGE"): "CITY OF ORANGE",
    ("ESSEX", "SOUTH ORANGE"): "SOUTH ORANGE VILLAGE",
    ("MONMOUTH", "SHREWSBURY"): "SHREWSBURY BOROUGH",
    ("MORRIS", "BOONTON"): "BOONTON TOWN",
    ("SOMERSET", "PEAPACK-GLADSTONE"): "PEAPACK AND GLADSTONE",
}


# Towns that no longer exist, so today's Census list does not have them.
# Pine Valley (11 residents) merged into Pine Hill on January 1, 2022.
FORMER_TOWNS = {("Camden", "PINE VALLEY BORO PD")}


def get_file(year: int, folder: Path) -> Path:
    """Use a file already in the folder, or download it."""
    path = folder / f"{year}.xlsx"
    if path.exists():
        return path
    folder.mkdir(parents=True, exist_ok=True)
    response = requests.get(os.environ.get("NJ_UCR_URL", URLS[year]), timeout=60)
    response.raise_for_status()
    if not response.content.startswith(b"PK"):  # every .xlsx is a zip file
        raise RuntimeError(f"{year}: the site did not return an Excel file. Save it as {path}")
    path.write_bytes(response.content)
    return path


def parse(path: Path, year: int) -> pd.DataFrame:
    """One row per police agency, checked against the totals printed in the report."""
    book = openpyxl.load_workbook(path, data_only=True)
    agencies, title_found = [], False
    for sheet in book:
        rows, county_total, agency, in_total = [], None, None, False
        for cells in sheet.iter_rows(max_col=12, values_only=True):
            first = str(cells[0] or "").strip()
            second = str((cells + (None,))[1] or "").strip()
            if f"JAN - {year} TO DEC - {year}" in second:
                title_found = True
            elif re.fullmatch(r"NJ\w{7}", first):
                agency, in_total = (first, second, cells[2]), False
            elif "County Totals" in first or "County Totals" in second:
                in_total = True
            elif second == "Number of Offenses":
                counts = [int(c or 0) for c in cells[3:11]]
                if in_total:
                    county_total = counts
                else:
                    rows.append([sheet.title.strip(), *agency, *counts, int(cells[11])])
        if not rows:
            continue  # the index sheet
        sums = [sum(r[i] for r in rows) for i in range(4, 12)]
        if county_total != sums:
            raise ValueError(f"{year} {sheet.title}: agencies add up to {sums}, not {county_total}")
        agencies += rows

    if not title_found:
        raise ValueError(f"{path.name} is not the full-year report for {year}")
    columns = ["county", "agency_ori", "agency_name", "agency_population", *COUNTS]
    df = pd.DataFrame(agencies, columns=[*columns, "months_reported"])
    # The 2020 report lists one agency twice with identical numbers
    return df.drop_duplicates().reset_index(drop=True)


# ---------- matching agencies to towns ----------


def _key(name: str) -> str:
    name = name.upper().replace("MOUNT ", "MT ").replace("SAINT ", "ST ")
    return re.sub(r"[^A-Z]", "", name)


def town_index(census: pd.DataFrame) -> dict[tuple[str, str], list[tuple[str, str]]]:
    """(county, town name) -> [(town type, geoid)] from Census names such as
    'Hoboken city, Hudson County, New Jersey'."""
    index: dict[tuple[str, str], list[tuple[str, str]]] = {}
    for name, geoid in zip(census["name"], census["geoid"], strict=True):
        town, county = name.split(", ")[:2]
        base, _, kind = town.rpartition(" ")
        if kind not in TOWN_TYPES.values():
            base, kind = town, ""
        county = county.removesuffix(" County").upper()
        index.setdefault((county, _key(base)), []).append((kind, geoid))
    return index


def find_town(county: str, agency: str, index: dict) -> str | None:
    """Return the Census geoid for a town police department, or None."""
    county = county.upper()
    name = re.sub(r"\(.*?\)", "", agency.upper())
    name = re.sub(r"\b(PD|POLICE)\b.*$", "", name).strip()
    name = ALIASES.get((county, name), name)

    # First the full name, so that "Egg Harbor City" is not read as a type of "Egg Harbor"
    matches = index.get((county, _key(name)), [])
    base, _, last = name.rpartition(" ")
    if not matches and last in TOWN_TYPES:
        same_name = index.get((county, _key(base)), [])
        matches = [m for m in same_name if m[0] == TOWN_TYPES[last]]
    return matches[0][1] if len(matches) == 1 else None


def transform(agencies: pd.DataFrame, census: pd.DataFrame) -> pd.DataFrame:
    """Keep town police departments and attach the Census geoid."""
    # Agencies without a resident population: sheriffs, prosecutors, campus and transit
    # police. State Police rows cover many towns at once and cannot be split.
    is_state_police = agencies["agency_name"].str.match(r"(STATE POLICE|SP:)")
    towns = agencies[(agencies["agency_population"].fillna(0) > 0) & ~is_state_police].copy()

    # Only skipped while they have no offenses: otherwise the check below stops the run,
    # because those offenses would belong to the town they merged into.
    former = [
        (county, name) in FORMER_TOWNS and total == 0
        for county, name, total in zip(
            towns["county"], towns["agency_name"], towns["total"], strict=True
        )
    ]
    towns = towns[~pd.Series(former, index=towns.index)]

    index = town_index(census)
    geoids = [
        find_town(county, agency, index)
        for county, agency in zip(towns["county"], towns["agency_name"], strict=True)
    ]
    towns.insert(0, "geoid", geoids)
    if (unmatched := towns[towns["geoid"].isna()]).size:
        raise ValueError(f"No town found for: {unmatched['agency_name'].tolist()}")
    if (repeated := towns[towns["geoid"].duplicated(keep=False)]).size:
        raise ValueError(f"Several agencies for one town: {repeated['agency_name'].tolist()}")
    return towns.sort_values("geoid").reset_index(drop=True)
