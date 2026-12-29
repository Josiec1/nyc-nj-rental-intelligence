"""Copy the clean tables from S3 to the RAW schema in Snowflake.

One mapped task per table. Each run replaces the whole table, so it can be repeated.
The 10 million single complaints stay in S3, where Athena can query them: the scores
only need the monthly counts per neighborhood.
"""

import io
import os
from datetime import datetime, timedelta

import boto3
import pandas as pd
from airflow.sdk import Asset, dag, task

from include import s3 as s3_files
from include import snowflake_db

TABLES = [
    "zillow_zori",
    "census_acs",
    "nj_crime",
    "crime_by_neighborhood",
    "nyc_neighborhoods",
    "nyc_tract_to_nta",
    "zip_areas",
]


def read_table(s3, bucket: str, table: str) -> pd.DataFrame:
    """Read all files of a table. Folder names such as report_year=2024 become columns."""
    frames = []
    for key in s3_files.list_objects(s3, bucket, f"clean/{table}/"):
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        df = pd.read_parquet(io.BytesIO(body))
        for part in key.split("/")[2:-1]:
            name, value = part.split("=")
            df[name] = int(value) if value.isdigit() else value
        frames.append(df)
    if not frames:
        raise RuntimeError(f"Nothing in S3 under clean/{table}/: run its DAG first")
    return pd.concat(frames, ignore_index=True)


@dag(
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["snowflake"],
    doc_md=__doc__,
)
def snowflake_load():
    @task(max_active_tis_per_dagrun=3, map_index_template="{{ table_name }}")
    def load(table: str) -> str:
        from airflow.sdk import get_current_context

        get_current_context()["table_name"] = table
        df = read_table(boto3.client("s3"), os.environ["S3_BUCKET"], table)
        with snowflake_db.connect() as connection:
            rows = snowflake_db.replace_table(connection, df, table)
        if rows != len(df):
            raise RuntimeError(f"{table}: {len(df)} rows in S3, but {rows} in Snowflake")
        return f"{table}: {rows:,} rows"

    @task(outlets=[Asset("snowflake_raw")])  # starts area_scores
    def summarize(results: list[str]) -> None:
        print("\n" + "\n".join(results))

    summarize(load.expand(table=TABLES))


snowflake_load()
