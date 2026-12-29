"""Register the clean/ files as tables in the Glue Data Catalog, and query them with Athena.

The tables are described here instead of being guessed by a Glue crawler: the column
types are known, creating a table is free, and the definitions are kept in git.
"""

import time

DATABASE = "rental"

YEARS = {"type": "integer", "range": "2006,2040"}
MONTHS = {"type": "date", "format": "yyyy-MM", "range": "2026-01,NOW"}
# table: (columns, partition), where partition is None or (column, type, projection)
TABLES: dict[str, tuple] = {
    "zillow_zori": (
        "zip_code string, state string, county string, city string, metro string, "
        "month date, rent_index double",
        ("snapshot_month", "string", MONTHS),
    ),
    "census_acs": (
        "geoid string, area_type string, name string, population bigint, "
        "median_household_income bigint, median_gross_rent bigint, occupied_homes bigint, "
        "renter_homes bigint",
        ("acs_year", "int", YEARS),
    ),
    "nj_crime": (
        "geoid string, county string, agency_ori string, agency_name string, "
        "agency_population bigint, murder bigint, rape bigint, robbery bigint, "
        "aggravated_assault bigint, burglary bigint, larceny bigint, auto_theft bigint, "
        "total bigint, months_reported bigint",
        ("report_year", "int", YEARS),
    ),
    "nypd_complaints": (
        "latitude double, longitude double, complaint_id string, report_date date, "
        "occurred_date date, occurred_time string, borough string, precinct int, "
        "offense_code int, offense string, category string, premises string, nta_code string",
        ("report_year", "int", YEARS),
    ),
    "crime_by_neighborhood": (
        "nta_code string, month date, felonies bigint, home_felonies bigint, misdemeanors bigint, "
        "violations bigint, total bigint",
        None,
    ),
    "nyc_neighborhoods": (
        "nta_code string, nta_name string, borough string, is_residential boolean",
        None,
    ),
    "nyc_tract_to_nta": ("geoid string, nta_code string", None),
}


def create_table_sql(table: str, bucket: str) -> str:
    columns, partition = TABLES[table]
    # Backticks keep names such as `month` and `name` safe from Hive's reserved words
    quoted = ", ".join("`{}` {}".format(*c.split()) for c in columns.split(", "))
    lines = [f"CREATE EXTERNAL TABLE {DATABASE}.{table} ({quoted})"]
    properties = {}
    if partition:
        name, sql_type, projection = partition
        lines.append(f"PARTITIONED BY (`{name}` {sql_type})")
        # Partition projection: Athena works out the folder names by itself, so new
        # months and years are visible without registering each partition.
        properties = {"projection.enabled": "true"}
        properties |= {f"projection.{name}.{k}": v for k, v in projection.items()}
    lines += ["STORED AS PARQUET", f"LOCATION 's3://{bucket}/clean/{table}/'"]
    if properties:
        pairs = ", ".join(f"'{k}'='{v}'" for k, v in properties.items())
        lines.append(f"TBLPROPERTIES ({pairs})")
    return "\n".join(lines)


def run(client, bucket: str, sql: str, wait: float = 1.0) -> tuple[list[list[str]], int]:
    """Run one statement. Returns (rows, bytes scanned); the first row holds the names."""
    query = client.start_query_execution(
        QueryString=sql,
        ResultConfiguration={"OutputLocation": f"s3://{bucket}/athena_results/"},
    )["QueryExecutionId"]
    while True:
        info = client.get_query_execution(QueryExecutionId=query)["QueryExecution"]
        state = info["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(wait)
    if state != "SUCCEEDED":
        reason = info["Status"].get("StateChangeReason", "no reason given")
        raise RuntimeError(f"Athena {state}: {reason}\n{sql}")
    result = client.get_query_results(QueryExecutionId=query)["ResultSet"]
    rows = [[c.get("VarCharValue", "") for c in r["Data"]] for r in result["Rows"]]
    return rows, info.get("Statistics", {}).get("DataScannedInBytes", 0)
