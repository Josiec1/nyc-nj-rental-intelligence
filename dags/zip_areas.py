"""How much land each ZIP code shares with each NYC census tract and NJ municipality.

No schedule: the 2020 borders are fixed. Run it once.
"""

import io
import os
from datetime import datetime, timedelta

import boto3
import pandas as pd
from airflow.sdk import dag, task

from include import http
from include import zip_areas as areas


@dag(
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["reference"],
    doc_md=__doc__,
)
def zip_areas():
    @task
    def load() -> None:
        s = http.session()
        df = pd.concat([areas.fetch(s, kind) for kind in areas.FILES], ignore_index=True)
        areas.validate(df)
        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False)
        boto3.client("s3").put_object(
            Bucket=os.environ["S3_BUCKET"],
            Key="clean/zip_areas/zip_areas.parquet",
            Body=buffer.getvalue(),
        )
        summary = df.groupby("area_type")[["zip_code", "geoid"]].nunique().to_dict("index")
        print(f"Loaded: {len(df)} overlaps, {summary}")

    load()


zip_areas()
