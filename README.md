# NYC & NJ Rental Market Intelligence Platform

A data platform that combines rent, crime, census and subway data to score
neighborhoods in New York City and New Jersey.

**Status:** phase 2 of 6. Rent, crime and census data load into S3; everything else is planned.

## Architecture

```mermaid
flowchart LR
    Z[Zillow ZORI] --> A[Airflow]
    N[NYPD complaints] --> A
    C[Census ACS] --> A
    J[NJ State Police reports] --> A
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

Open http://localhost:8080 (user `airflow`, password `airflow`) and unpause the
DAGs. Unpausing starts the most recent scheduled run by itself. The first run of
`nypd_complaints_incremental` backfills everything since 2006 and takes much longer.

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
raw/nypd_complaints/report_month=YYYY-MM/complaints.parquet    one row per complaint, as received
raw/census_acs/acs_year=YYYY/responses.json                    original API answers
clean/census_acs/acs_year=YYYY/acs.parquet                     one row per NYC tract or NJ town
raw/nj_ucr/report_year=YYYY/report.xlsx                        original Excel report
clean/nj_crime/report_year=YYYY/nj_crime.parquet               one row per NJ town with its own police
state/nypd_complaints.json                                     watermark: last month loaded
```

## Design decisions

- **Full snapshots, not appends.** Each Zillow file contains the full history. A
  snapshot per month keeps earlier versions, and re-running overwrites the same keys.
- **The raw layer keeps the original CSV.** If the transform has a bug, the clean
  layer can be rebuilt without downloading again.
- **Watermark plus partition overwrite for crime data.** A small state file in S3 records
  the last month loaded. Each run loads the months after it, and each month overwrites
  its own partition, so a retry cannot create duplicates. The watermark only moves after
  every month has succeeded.
- **Three months of lookback.** Recent complaints can still be added or corrected, so
  each run loads the last three months again.
- **Row counts are checked against the source.** A month is only written if the number
  of downloaded rows matches `count(*)` in the API.
- **No suspect or victim details.** The score does not need them, so they are not stored.
- **NYC and NJ crime have different detail.** NYC publishes every complaint with
  coordinates. NJ publishes yearly counts per police department, which are matched to
  Census towns by name. The scores have to respect that difference.
- **Unknown is not zero.** NJ towns without their own police are left out instead of
  shown as crime free, and `months_reported` marks departments that sent only part of
  a year.
- **LocalExecutor.** One machine does not need Celery, Redis and separate workers.

## Build log

| Phase | What was done | Data volume | Problems and fixes |
| --- | --- | --- | --- |
| 1 | Airflow DAG loads Zillow rent data to S3 | 21,935 rows, 391 ZIP codes (NJ 239, NYC 152), Jan 2015 to Nov 2026 | Only about 39% of ZIP-month pairs have a value, because Zillow leaves months without enough data blank |
| 2 | Incremental load of NYPD complaints and yearly loads of Census ACS and NJ crime data | 10,498,545 complaints, Jan 2006 to Sep 2026 (249 months, 260 MB); 2,327 NYC tracts and 564 NJ municipalities; NJ crime counts for 472 to 487 towns a year, 2020 to 2024 | First run loaded 249 months, second run only 3 (147,032 rows). 1,106 rows repeat a complaint number in the source, to be removed in the Spark step |

## Data sources

Rent data: Zillow Observed Rent Index (ZORI), [Zillow Research](https://www.zillow.com/research/data/).

Crime data: NYPD Complaint Data [Historic](https://data.cityofnewyork.us/d/qgea-i56i) and
[Current](https://data.cityofnewyork.us/d/5uac-w243), NYC Open Data.

Population, income and rent: American Community Survey 5-year estimates, U.S. Census Bureau.

NJ crime: [Uniform Crime Reports](https://njsp.njoag.gov/crime-reports/), New Jersey State Police.
