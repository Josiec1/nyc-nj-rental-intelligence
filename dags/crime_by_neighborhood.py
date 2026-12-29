"""Clean NYPD complaints with Spark and count them per neighborhood.

sync_raw   copy new and changed raw files from S3 to the local disk
spark_job  clean, remove duplicates, find the neighborhood of each complaint
publish    check the row counts, then upload the result to clean/

Runs by itself each time nypd_complaints_incremental finishes. Needs nyc_boundaries
to have run once. Spark runs in local mode: this data fits on one machine. The raw
files are copied first because Spark reads them more than once.
"""

import json
import os
from datetime import datetime, timedelta
from pathlib import Path

import boto3
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Asset, dag, task

from include import s3 as s3_files

DATA_DIR = Path(os.environ.get("DATA_DIR", "/opt/airflow/data"))
RAW = DATA_DIR / "nypd_complaints"
BOUNDARIES = DATA_DIR / "nyc_boundaries"
OUT = DATA_DIR / "spark_output"
JOB = Path(__file__).parents[1] / "spark" / "clean_crime.py"


@dag(
    schedule=[Asset("nypd_complaints_raw")],
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["spark", "crime"],
    doc_md=__doc__,
)
def crime_by_neighborhood():
    @task
    def sync_raw() -> None:
        s3, bucket = boto3.client("s3"), os.environ["S3_BUCKET"]
        for prefix, folder in {
            "raw/nypd_complaints/": RAW,
            "raw/nyc_boundaries/": BOUNDARIES,
        }.items():
            downloaded, total = s3_files.download_changed(s3, bucket, prefix, folder)
            if total == 0:
                raise RuntimeError(f"Nothing in S3 under {prefix}: run its DAG first")
            print(f"{prefix}: downloaded {downloaded} of {total} files")

    spark_job = BashOperator(
        task_id="spark_job",
        bash_command=(
            "spark-submit --master 'local[4]' --driver-memory ${SPARK_DRIVER_MEMORY:-4g} "
            f"{JOB} --raw {RAW} --boundaries {BOUNDARIES}/nta_2020.geojson --out {OUT}"
        ),
    )

    @task
    def publish() -> dict:
        metrics = json.loads((OUT / "metrics.json").read_text())
        rows = metrics["rows_written"]
        located = metrics["rows_in_neighborhood_counts"]
        lost = metrics["without_coordinates"] + metrics["outside_neighborhoods"]
        problems = []
        if metrics["duplicates_removed"] > 0.001 * metrics["rows_read"]:
            problems.append("more than 0.1% duplicates")
        if metrics["without_report_date"]:
            problems.append("rows without a report date")
        if located + lost != rows:
            problems.append(f"{rows} rows, but {located} located and {lost} not located")
        if located < 0.95 * rows:
            problems.append("less than 95% of complaints have a neighborhood")
        if problems:
            raise ValueError(f"Not published: {'; '.join(problems)}. Metrics: {metrics}")

        s3, bucket = boto3.client("s3"), os.environ["S3_BUCKET"]
        for folder, name in {
            "complaints": "nypd_complaints",
            "by_neighborhood": "crime_by_neighborhood",
        }.items():
            files = s3_files.upload_folder(s3, bucket, OUT / folder, f"clean/{name}/")
            print(f"clean/{name}/: {files} files")
        return metrics

    sync_raw() >> spark_job >> publish()


crime_by_neighborhood()
