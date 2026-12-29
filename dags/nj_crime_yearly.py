"""New Jersey crime counts per town and year, from the State Police Excel reports.

Each year is one mapped task: keep the original file in raw/, then read it, check it
against the county totals printed in the report, match police departments to Census
towns, and write clean/.

There is no schedule: every new report has a new web address, which has to be added
to URLS in include/nj_crime.py first. Needs census_acs_yearly to have run once.

A town that is missing here has no police department of its own (the State Police
covers it), so its crime count is unknown, not zero.
"""

import io
import os
from datetime import datetime, timedelta
from pathlib import Path

import boto3
import pandas as pd
from airflow.sdk import dag, task

from include import nj_crime

DATA_DIR = Path(os.environ.get("DATA_DIR", "/opt/airflow/data")) / "nj_ucr"


def read_census_towns(s3, bucket: str) -> pd.DataFrame:
    keys = s3.list_objects_v2(Bucket=bucket, Prefix="clean/census_acs/").get("Contents", [])
    if not keys:
        raise RuntimeError("No Census data in S3: run census_acs_yearly first")
    latest = max(o["Key"] for o in keys)  # acs_year=YYYY sorts by year
    body = s3.get_object(Bucket=bucket, Key=latest)["Body"].read()
    df = pd.read_parquet(io.BytesIO(body))
    return df[df["area_type"] == "nj_municipality"]


@dag(
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["batch", "crime"],
    doc_md=__doc__,
)
def nj_crime_yearly():
    @task(max_active_tis_per_dagrun=2)
    def load_year(year: int) -> dict:
        s3, bucket = boto3.client("s3"), os.environ["S3_BUCKET"]
        path = nj_crime.get_file(year, DATA_DIR)
        s3.upload_file(str(path), bucket, f"raw/nj_ucr/report_year={year}/report.xlsx")

        agencies = nj_crime.parse(path, year)
        census = read_census_towns(s3, bucket)
        towns = nj_crime.transform(agencies, census)

        buffer = io.BytesIO()
        towns.to_parquet(buffer, index=False)
        key = f"clean/nj_crime/report_year={year}/nj_crime.parquet"
        s3.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
        return {
            "year": year,
            "agencies": len(agencies),
            "towns": len(towns),
            "towns_in_census": len(census),
            "partial_year": int((towns["months_reported"] < 12).sum()),
            "offenses": int(towns["total"].sum()),
        }

    @task
    def summarize(results: list[dict]) -> None:
        print("\n" + pd.DataFrame(list(results)).to_string(index=False))

    summarize(load_year.expand(year=sorted(nj_crime.URLS)))


nj_crime_yearly()
