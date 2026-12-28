# NYC & NJ Rental Market Intelligence Platform

A data platform that combines rent, crime, census and subway data to score
neighborhoods in New York City and New Jersey.

**Status:** phase 1 of 6. The rent pipeline is built; everything else is planned.

## Architecture

```mermaid
flowchart LR
    Z[Zillow ZORI] --> A[Airflow]
    N[NYC / NJ crime] -.-> A
    C[Census ACS] -.-> A
    M[MTA GTFS-Realtime] -.-> K[Kafka API / Redpanda] -.-> SS[Spark Structured Streaming]
    A --> S3[(S3: raw / clean)]
    SS -.-> S3
    S3 -.-> SP[PySpark + Sedona] -.-> S3
    S3 -.-> G[Glue + Athena]
    S3 -.-> D[Snowflake + dbt] -.-> ST[Streamlit]
```

Solid lines are built. Dotted lines are planned.

## Run it

Needs Docker Desktop with at least 4 GB of memory, an S3 bucket, and an IAM user
with the policy in `infra/s3_policy.json`.

```bash
cp .env.example .env        # then fill in the AWS keys and bucket name
docker compose up -d        # first start downloads images
docker compose exec airflow-scheduler python /opt/airflow/scripts/check_setup.py
```

Open http://localhost:8080 (user `airflow`, password `airflow`) and unpause
`zillow_rent_monthly`. Unpausing starts the most recent scheduled run by itself.

To also start Kafka and Spark: `docker compose --profile kafka --profile spark up -d`

| Service | URL |
| --- | --- |
| Airflow | http://localhost:8080 |
| Redpanda Console | http://localhost:8085 |
| Spark master | http://localhost:8081 |

## Tests

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
pytest && ruff check .
```

## Data layout

```
raw/zillow_zori/snapshot_month=YYYY-MM/zori_zip.csv            original file, all US ZIPs
clean/zillow_zori/snapshot_month=YYYY-MM/zori_nyc_nj.parquet   one row per ZIP per month
```

## Design decisions

- **Full snapshots, not appends.** Each Zillow file contains the full history. A
  snapshot per month keeps earlier versions, and re-running overwrites the same keys.
- **The raw layer keeps the original CSV.** If the transform has a bug, the clean
  layer can be rebuilt without downloading again.
- **LocalExecutor.** One machine does not need Celery, Redis and separate workers.

## Build log

| Phase | What was done | Data volume | Problems and fixes |
| --- | --- | --- | --- |
| 1 | Airflow DAG loads Zillow rent data to S3 | 21,935 rows, 391 ZIP codes (NJ 239, NYC 152), Jan 2015 to Nov 2026 | Only about 39% of ZIP-month pairs have a value, because Zillow leaves months without enough data blank |

## Data sources

Rent data: Zillow Observed Rent Index (ZORI), [Zillow Research](https://www.zillow.com/research/data/).
