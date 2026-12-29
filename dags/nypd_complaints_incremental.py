"""Incremental load of NYPD complaints: Socrata API -> Parquet -> S3 raw/.

plan              read the watermark (last month loaded) and list the months to load
load_year         download those months, one mapped task per year
advance_watermark save the new watermark, only after every month succeeded

The first run has no watermark, so it backfills everything since 2006.
Later runs load new months, plus the last 3 months again to catch corrections.
Each month overwrites its own S3 file, so running twice never creates duplicates.
"""

import json
import os
from datetime import UTC, datetime, timedelta

import boto3
from airflow.sdk import Asset, Param, dag, get_current_context, task

from include import nypd

STATE_KEY = "state/nypd_complaints.json"


@dag(
    schedule="0 13 * * 1",  # weekly check; the source itself changes every quarter
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=2)},
    params={
        "full_refresh": Param(
            False, type="boolean", description="Ignore the watermark and reload since 2006"
        )
    },
    tags=["batch", "crime", "incremental"],
    doc_md=__doc__,
)
def nypd_complaints_incremental():
    @task
    def plan() -> list[dict]:
        bucket, s3 = os.environ["S3_BUCKET"], boto3.client("s3")
        watermark = None
        if not get_current_context()["params"]["full_refresh"]:
            try:
                state = s3.get_object(Bucket=bucket, Key=STATE_KEY)["Body"].read()
                watermark = json.loads(state)["last_loaded_month"]
            except s3.exceptions.NoSuchKey:
                pass  # first run

        s = nypd.api_session()
        historic_latest = nypd.latest_month(s, nypd.HISTORIC)
        latest = max(historic_latest, nypd.latest_month(s, nypd.CURRENT))
        months = nypd.months_to_load(watermark, latest)
        print(f"Watermark: {watermark}. Source goes up to {latest}. Months to load: {len(months)}")
        return [
            {"months": year, "historic_latest": historic_latest}
            for year in nypd.group_by_year(months)
        ]

    # Two at a time: polite to the API and light on a laptop
    @task(max_active_tis_per_dagrun=2, map_index_template="{{ year }}")
    def load_year(batch: dict) -> dict:
        get_current_context()["year"] = batch["months"][0][:4]
        bucket, s3, s = os.environ["S3_BUCKET"], boto3.client("s3"), nypd.api_session()
        rows = 0
        for month in batch["months"]:
            dataset = nypd.pick_dataset(month, batch["historic_latest"])
            df = nypd.fetch_month(s, dataset, month)
            key = f"raw/nypd_complaints/report_month={month}/complaints.parquet"
            s3.put_object(Bucket=bucket, Key=key, Body=nypd.to_parquet_bytes(df))
            print(f"{month}: {len(df):,} rows from {dataset}")
            rows += len(df)
        return {"rows": rows, "last_month": batch["months"][-1]}

    @task(outlets=[Asset("nypd_complaints_raw")])  # starts crime_by_neighborhood
    def advance_watermark(results: list[dict]) -> None:
        results = list(results)
        state = {
            "last_loaded_month": max(r["last_month"] for r in results),
            "rows_in_last_run": sum(r["rows"] for r in results),
            "updated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        }
        boto3.client("s3").put_object(
            Bucket=os.environ["S3_BUCKET"], Key=STATE_KEY, Body=json.dumps(state)
        )
        print(f"Loaded: {state}")

    advance_watermark(load_year.expand(batch=plan()))


nypd_complaints_incremental()
