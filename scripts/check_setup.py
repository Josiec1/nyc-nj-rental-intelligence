"""Check that accounts and keys work, before running the DAG.

docker compose exec airflow-scheduler python /opt/airflow/scripts/check_setup.py
"""

import os
import sys

import boto3
import requests

from include import nypd, snowflake_db
from include.zori import ZORI_URL


def check_zillow() -> str:
    with requests.get(ZORI_URL, stream=True, timeout=30) as r:
        r.raise_for_status()
        header = next(r.iter_lines()).decode()
    if "RegionName" not in header:
        raise RuntimeError("the file does not look like the ZORI CSV")
    return f"latest month is {header.split(',')[-1]}"


def check_s3() -> str:
    bucket = os.environ.get("S3_BUCKET")
    if not bucket:
        raise RuntimeError("S3_BUCKET is empty in .env")
    s3 = boto3.client("s3")
    s3.put_object(Bucket=bucket, Key="_setup_check", Body=b"ok")
    s3.delete_object(Bucket=bucket, Key="_setup_check")
    return f"can write to s3://{bucket}"


def check_census() -> str:
    key = os.environ.get("CENSUS_API_KEY")
    if not key:
        raise RuntimeError("CENSUS_API_KEY is empty in .env")
    try:
        r = requests.get(
            "https://api.census.gov/data/2023/acs/acs5",
            params={"get": "NAME", "for": "us:1", "key": key},
            timeout=30,
        )
        r.json()
    except requests.RequestException:
        # The original error text contains the URL, and so the key: do not print it.
        raise RuntimeError("request failed: is the key activated?") from None
    return "key works"


def check_nyc() -> str:
    s = nypd.api_session()
    found = []
    for name, dataset in [("historic", nypd.HISTORIC), ("current", nypd.CURRENT)]:
        month = nypd.latest_month(s, dataset)
        # One row with every column we need: fails if a column was renamed
        params = {"$select": ",".join(nypd.COLUMNS), "$limit": 1}
        nypd._get(s, dataset, "json", params)
        found.append(f"{name} up to {month} ({nypd.count_month(s, dataset, month):,} rows)")
    token = "with token" if os.environ.get("NYC_APP_TOKEN") else "no token"
    return ", ".join(found) + f", {token}"


def check_snowflake() -> str:
    if not os.environ.get("SNOWFLAKE_ACCOUNT"):
        return "not set up yet (needed from phase 4)"
    with snowflake_db.connect() as connection, connection.cursor() as cursor:
        role, warehouse = cursor.execute("SELECT current_role(), current_warehouse()").fetchone()
    return f"signed in as {role}, warehouse {warehouse}"


failed = False
CHECKS = [
    ("Zillow", check_zillow),
    ("S3", check_s3),
    ("Census", check_census),
    ("NYC Open Data", check_nyc),
    ("Snowflake", check_snowflake),
]
for name, check in CHECKS:
    try:
        print(f"[ OK ] {name}: {check()}")
    except Exception as e:
        failed = True
        print(f"[FAIL] {name}: {e}")
sys.exit(failed)
