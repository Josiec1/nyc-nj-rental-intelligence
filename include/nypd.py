"""Extract logic for NYPD complaint data from NYC Open Data (Socrata API).

The city publishes two datasets with the same main columns:
  historic  2006 to the end of the last full year, refreshed once a year
  current   this year so far, refreshed every quarter

Everything is loaded by report month. One month is one S3 partition.
"""

import io
import os
from datetime import date

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from include.http import session

BASE_URL = "https://data.cityofnewyork.us/resource"
HISTORIC = "qgea-i56i"
CURRENT = "5uac-w243"

FIRST_MONTH = "2006-01"
LOOKBACK_MONTHS = 3
PAGE_SIZE = 50_000

# Only what the neighborhood score needs. Suspect and victim details are left out.
COLUMNS = [
    "cmplnt_num",
    "rpt_dt",
    "cmplnt_fr_dt",
    "cmplnt_fr_tm",
    "boro_nm",
    "addr_pct_cd",
    "ky_cd",
    "ofns_desc",
    "law_cat_cd",
    "prem_typ_desc",
    "latitude",
    "longitude",
]
# The raw layer stores text exactly as received. Types are set later, in Spark.
SCHEMA = pa.schema([(c, pa.string()) for c in COLUMNS])


# ---------- months ----------


def add_months(month: str, n: int) -> str:
    year, m = map(int, month.split("-"))
    index = year * 12 + (m - 1) + n
    return f"{index // 12}-{index % 12 + 1:02d}"


def month_range(first: str, last: str) -> list[str]:
    months = []
    while first <= last:
        months.append(first)
        first = add_months(first, 1)
    return months


def months_to_load(watermark: str | None, latest: str) -> list[str]:
    """Which months does this run need?

    No watermark: everything (the backfill).
    Otherwise: months after the watermark, plus the last few loaded months again,
    because the police can add or change recent complaints.
    """
    if watermark is None:
        return month_range(FIRST_MONTH, latest)
    start = max(FIRST_MONTH, add_months(watermark, 1 - LOOKBACK_MONTHS))
    return month_range(start, latest)


def group_by_year(months: list[str]) -> list[list[str]]:
    """One Airflow task per year, so that a failure only repeats that year."""
    years: dict[str, list[str]] = {}
    for m in months:
        years.setdefault(m[:4], []).append(m)
    return list(years.values())


# ---------- API ----------


def api_session():
    token = os.environ.get("NYC_APP_TOKEN")
    return session({"X-App-Token": token} if token else None)


def _get(s, dataset: str, extension: str, params: dict):
    base = os.environ.get("NYC_API_URL", BASE_URL)
    response = s.get(f"{base}/{dataset}.{extension}", params=params, timeout=300)
    if not response.ok:
        raise RuntimeError(f"{dataset} returned {response.status_code}: {response.text[:300]}")
    return response


def latest_month(s, dataset: str) -> str:
    """Month of the newest report date in a dataset."""
    rows = _get(s, dataset, "json", {"$select": "max(rpt_dt) as latest"}).json()
    return rows[0]["latest"][:7]


def pick_dataset(month: str, historic_latest: str) -> str:
    return HISTORIC if month <= historic_latest else CURRENT


def _where(month: str) -> str:
    start, end = f"{month}-01", f"{add_months(month, 1)}-01"
    date.fromisoformat(start)  # fail early on a malformed month
    return f"rpt_dt >= '{start}T00:00:00' AND rpt_dt < '{end}T00:00:00'"


def count_month(s, dataset: str, month: str) -> int:
    params = {"$select": "count(*) as n", "$where": _where(month)}
    return int(_get(s, dataset, "json", params).json()[0]["n"])


def fetch_month(s, dataset: str, month: str, page_size: int = PAGE_SIZE) -> pd.DataFrame:
    """Download one month, page by page, then compare with the row count at the source."""
    expected = count_month(s, dataset, month)
    if expected == 0:
        # Every month has crime reports, so zero means the source has a gap. Stop here,
        # or the watermark would move past a month that was never loaded.
        raise RuntimeError(f"{month}: no rows in {dataset}")
    pages, offset = [], 0
    while offset < expected:
        params = {
            "$select": ",".join(COLUMNS),
            "$where": _where(month),
            "$order": ":id",  # without a fixed order, pages can overlap or skip rows
            "$limit": page_size,
            "$offset": offset,
        }
        text = _get(s, dataset, "csv", params).text
        page = pd.read_csv(io.StringIO(text), dtype=str, keep_default_na=False, na_values=[""])
        if page.empty:
            break
        pages.append(page)
        offset += len(page)

    df = pd.concat(pages, ignore_index=True) if pages else pd.DataFrame(columns=COLUMNS, dtype=str)
    if len(df) != expected:
        raise RuntimeError(f"{month}: downloaded {len(df)} rows, but the source has {expected}")
    return df


def to_parquet_bytes(df: pd.DataFrame) -> bytes:
    buffer = io.BytesIO()
    table = pa.Table.from_pandas(df[COLUMNS], schema=SCHEMA, preserve_index=False)
    pq.write_table(table, buffer)
    return buffer.getvalue()
