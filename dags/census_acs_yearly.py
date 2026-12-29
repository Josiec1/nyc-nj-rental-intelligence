"""Census ACS 5-year estimates: population, income, rent, share of renters.

Finds the newest published year, saves the original API answers to raw/ and a
clean table to clean/. NYC is by census tract, NJ is by municipality.

It runs every quarter to pick up a new year soon after it is published. Running
again for the same year overwrites the same S3 keys.
"""

import io
import json
import os
from datetime import datetime, timedelta

import boto3
from airflow.sdk import dag, task

from include import census


@dag(
    schedule="0 14 1 */3 *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["batch", "census"],
    doc_md=__doc__,
)
def census_acs_yearly():
    @task
    def extract() -> int:
        s = census.api_session()
        year = census.latest_year(s, datetime.now().date())
        boto3.client("s3").put_object(
            Bucket=os.environ["S3_BUCKET"],
            Key=f"raw/census_acs/acs_year={year}/responses.json",
            Body=json.dumps(census.fetch(s, year)),
        )
        return year

    @task
    def transform_and_load(year: int) -> None:
        s3, bucket = boto3.client("s3"), os.environ["S3_BUCKET"]
        raw = s3.get_object(Bucket=bucket, Key=f"raw/census_acs/acs_year={year}/responses.json")
        df = census.transform(json.load(raw["Body"]))
        census.validate(df)
        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False)
        key = f"clean/census_acs/acs_year={year}/acs.parquet"
        s3.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
        print(f"Loaded: year {year}, {df['area_type'].value_counts().to_dict()} to {key}")

    transform_and_load(extract())


census_acs_yearly()
