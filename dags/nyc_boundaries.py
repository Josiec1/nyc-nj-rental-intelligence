"""NYC neighborhood boundaries, and the list of census tracts in each neighborhood.

No schedule: the 2020 boundaries stay fixed until the next census. Run it once.
"""

import io
import os
from datetime import datetime, timedelta

import boto3
from airflow.sdk import dag, task

from include import boundaries, nypd


@dag(
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["reference"],
    doc_md=__doc__,
)
def nyc_boundaries():
    @task
    def load() -> None:
        s3, bucket = boto3.client("s3"), os.environ["S3_BUCKET"]
        ntas, tracts = boundaries.fetch(nypd.api_session())
        areas, lookup = boundaries.neighborhoods(ntas), boundaries.tract_to_nta(tracts)
        boundaries.validate(areas, lookup)

        files = {
            "raw/nyc_boundaries/nta_2020.geojson": boundaries.to_json(ntas),
            "raw/nyc_boundaries/tract_to_nta.json": boundaries.to_json(tracts),
        }
        for name, df in {"nyc_neighborhoods": areas, "nyc_tract_to_nta": lookup}.items():
            buffer = io.BytesIO()
            df.to_parquet(buffer, index=False)
            files[f"clean/{name}/{name}.parquet"] = buffer.getvalue()
        for key, body in files.items():
            s3.put_object(Bucket=bucket, Key=key, Body=body)
        residential = int(areas["is_residential"].sum())
        print(
            f"Loaded: {len(areas)} neighborhoods ({residential} residential), {len(lookup)} tracts"
        )

    load()


nyc_boundaries()
