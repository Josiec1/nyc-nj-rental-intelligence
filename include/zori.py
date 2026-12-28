"""Extract and transform logic for the Zillow Observed Rent Index (ZORI).

Kept free of Airflow and S3 code so it can be unit tested on its own.
"""

import re
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests

ZORI_URL = (
    "https://files.zillowstatic.com/research/public_csvs/zori/Zip_zori_uc_sfrcondomfr_sm_month.csv"
)

NYC_COUNTIES = {
    "New York County",
    "Kings County",
    "Queens County",
    "Bronx County",
    "Richmond County",
}

ID_COLUMNS = {
    "RegionName": "zip_code",
    "State": "state",
    "CountyName": "county",
    "City": "city",
    "Metro": "metro",
}

SCHEMA = pa.schema(
    [
        ("zip_code", pa.string()),
        ("state", pa.string()),
        ("county", pa.string()),
        ("city", pa.string()),
        ("metro", pa.string()),
        ("month", pa.date32()),
        ("rent_index", pa.float64()),
    ]
)

_MONTH_COLUMN = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def month_columns(columns) -> list[str]:
    """Zillow stores one column per month, named by month end, e.g. 2026-11-30."""
    return sorted(c for c in columns if _MONTH_COLUMN.match(c))


def download(dest: Path, url: str = ZORI_URL) -> Path:
    """Stream the CSV to disk. Writes to a temp name first so a failed
    download never leaves a half-written file that looks complete."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".part")
    with requests.get(url, stream=True, timeout=60) as response:
        response.raise_for_status()
        with tmp.open("wb") as f:
            for chunk in response.iter_content(chunk_size=1 << 20):
                f.write(chunk)
    tmp.replace(dest)
    return dest


def snapshot_month(csv_path: Path) -> str:
    """Latest month in the file, as YYYY-MM. This names the S3 partition."""
    months = month_columns(pd.read_csv(csv_path, nrows=0).columns)
    if not months:
        raise ValueError("No month columns found: has Zillow changed the file layout?")
    return months[-1][:7]


def transform(csv_path: Path) -> pd.DataFrame:
    """Filter to NYC + NJ and reshape from one column per month to one row per month."""
    # Read ZIPs as text: as numbers, 07030 (Hoboken) would become 7030.
    raw = pd.read_csv(csv_path, dtype={"RegionName": str})
    missing = set(ID_COLUMNS) - set(raw.columns)
    if missing:
        raise ValueError(f"Expected columns are missing: {sorted(missing)}")

    is_nyc = (raw["State"] == "NY") & raw["CountyName"].isin(NYC_COUNTIES)
    is_nj = raw["State"] == "NJ"

    df = (
        raw[is_nyc | is_nj]
        .rename(columns=ID_COLUMNS)
        .melt(
            id_vars=list(ID_COLUMNS.values()),
            value_vars=month_columns(raw.columns),
            var_name="month",
            value_name="rent_index",
        )
        .dropna(subset=["rent_index"])  # Zillow leaves months without enough data blank
    )
    df["zip_code"] = df["zip_code"].str.zfill(5)
    df["month"] = pd.to_datetime(df["month"]).dt.date
    return df.sort_values(["zip_code", "month"]).reset_index(drop=True)


def validate(df: pd.DataFrame) -> None:
    """Raise if the data looks wrong, so that bad data never reaches S3."""
    problems = []
    if absent := {"NY", "NJ"} - set(df["state"]):
        problems.append(f"no rows for {sorted(absent)}")
    if not df["zip_code"].str.fullmatch(r"\d{5}").all():
        problems.append("ZIP codes that are not 5 digits")
    if duplicates := int(df.duplicated(["zip_code", "month"]).sum()):
        problems.append(f"{duplicates} duplicate (zip_code, month) rows")
    if not df["rent_index"].between(100, 50_000).all():
        problems.append("rent values outside $100 to $50,000")
    if problems:
        raise ValueError("Validation failed: " + "; ".join(problems))


def write_parquet(df: pd.DataFrame, dest: Path) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(df, schema=SCHEMA, preserve_index=False), dest)
    return dest
