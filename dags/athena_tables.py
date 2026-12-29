"""Create the Athena tables over clean/, then check them with a few queries.

No schedule: run it again only when a table definition changes. New data shows up by
itself. Dropping an external table removes the definition, never the files in S3.
"""

import os
from datetime import datetime, timedelta

import boto3
from airflow.sdk import dag, task

from include import athena

EXAMPLES = {
    "Felonies per 1,000 residents, last 12 months, ten highest residential neighborhoods": """
        WITH people AS (
            SELECT t.nta_code, sum(c.population) AS population
            FROM rental.census_acs c
            JOIN rental.nyc_tract_to_nta t ON t.geoid = c.geoid
            WHERE c.acs_year = 2024
            GROUP BY t.nta_code
        ),
        recent AS (
            SELECT nta_code, sum(felonies) AS felonies
            FROM rental.crime_by_neighborhood
            WHERE month > (
                SELECT date_add('month', -12, max(month)) FROM rental.crime_by_neighborhood
            )
            GROUP BY nta_code
        )
        SELECT n.nta_name, n.borough, r.felonies, p.population,
               round(1000.0 * r.felonies / p.population, 1) AS per_1000
        FROM recent r
        JOIN people p ON p.nta_code = r.nta_code
        JOIN rental.nyc_neighborhoods n ON n.nta_code = r.nta_code
        WHERE n.is_residential
        ORDER BY per_1000 DESC
        LIMIT 10""",
    "NYPD complaints per year since 2020 (reads only those partitions)": """
        SELECT report_year, count(*) AS complaints
        FROM rental.nypd_complaints
        WHERE report_year >= 2020
        GROUP BY report_year
        ORDER BY report_year""",
}


def show(title: str, rows: list[list[str]], scanned: int) -> None:
    widths = [max(len(r[i]) for r in rows) for i in range(len(rows[0]))]
    print(f"\n{title}")
    for row in rows:
        print("  " + "  ".join(value.ljust(w) for value, w in zip(row, widths, strict=True)))
    print(f"  ({scanned / 1e6:.1f} MB scanned)")


@dag(
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["athena"],
    doc_md=__doc__,
)
def athena_tables():
    @task
    def create_tables() -> None:
        client, bucket = boto3.client("athena"), os.environ["S3_BUCKET"]
        athena.run(client, bucket, f"CREATE DATABASE IF NOT EXISTS {athena.DATABASE}")
        for table in athena.TABLES:
            athena.run(client, bucket, f"DROP TABLE IF EXISTS {athena.DATABASE}.{table}")
            athena.run(client, bucket, athena.create_table_sql(table, bucket))
            print(f"Created {athena.DATABASE}.{table}")

    @task
    def check_tables() -> None:
        client, bucket = boto3.client("athena"), os.environ["S3_BUCKET"]
        counts = " UNION ALL ".join(
            f"SELECT '{t}' AS table_name, count(*) AS row_count FROM {athena.DATABASE}.{t}"
            for t in athena.TABLES
        )
        rows, scanned = athena.run(client, bucket, f"{counts} ORDER BY table_name")
        show("Rows per table", rows, scanned)
        if empty := [name for name, count in rows[1:] if count == "0"]:
            raise ValueError(f"No rows in {empty}: does the location or partition match S3?")

        for title, sql in EXAMPLES.items():
            show(title, *athena.run(client, bucket, sql))

    create_tables() >> check_tables()


athena_tables()
