"""Monthly load of Zillow rent data (ZORI): CSV -> Parquet -> S3.

extract   download the CSV to the shared data/ folder
transform keep NYC + NJ, reshape to one row per ZIP per month, validate, write Parquet
load      upload the original CSV to raw/ and the Parquet to clean/

Each Zillow file holds the full history, and past months can be revised. So every
run stores a full snapshot under snapshot_month=YYYY-MM. Running again in the same
month overwrites the same S3 keys, which makes the DAG safe to re-run.
"""

import os
from datetime import datetime, timedelta
from pathlib import Path

import boto3
from airflow.sdk import dag, task

from include import zori

DATA_DIR = Path(os.environ.get("DATA_DIR", "/opt/airflow/data")) / "zillow_zori"


@dag(
    schedule="0 12 18 * *",  # Zillow updates around the 16th; leave two days of slack
    start_date=datetime(2026, 1, 1),
    catchup=False,  # the URL only serves the latest file, so past runs cannot be replayed
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["batch", "rent"],
    doc_md=__doc__,
)
def zillow_rent_monthly():
    @task
    def extract() -> str:
        url = os.environ.get("ZORI_URL", zori.ZORI_URL)
        return str(zori.download(DATA_DIR / "zori_zip.csv", url))

    @task
    def transform(csv_path: str) -> dict:
        df = zori.transform(Path(csv_path))
        zori.validate(df)
        parquet_path = zori.write_parquet(df, DATA_DIR / "zori_nyc_nj.parquet")
        result = {
            "csv_path": csv_path,
            "parquet_path": str(parquet_path),
            "snapshot_month": zori.snapshot_month(Path(csv_path)),
            "rows": len(df),
            "zip_codes": int(df["zip_code"].nunique()),
        }
        print(f"Transformed: {result}")  # real numbers for the README log
        return result

    @task
    def load(result: dict) -> list[str]:
        bucket = os.environ["S3_BUCKET"]
        partition = f"zillow_zori/snapshot_month={result['snapshot_month']}"
        uploads = {
            f"raw/{partition}/zori_zip.csv": result["csv_path"],
            f"clean/{partition}/zori_nyc_nj.parquet": result["parquet_path"],
        }
        s3 = boto3.client("s3")  # reads AWS_* from the environment (.env)
        for key, path in uploads.items():
            s3.upload_file(path, bucket, key)
            print(f"Uploaded s3://{bucket}/{key}")
        return list(uploads)

    load(transform(extract()))


zillow_rent_monthly()
