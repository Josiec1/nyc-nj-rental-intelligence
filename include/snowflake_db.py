"""Connect to Snowflake and load DataFrames."""

import os

import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

KEY_FILE = "/opt/airflow/keys/snowflake_key.p8"


def connect():
    """Sign in as the service user with a key pair: programs cannot use a password."""
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user="RENTAL_LOADER",
        private_key_file=os.environ.get("SNOWFLAKE_KEY_FILE", KEY_FILE),
        role="RENTAL_ROLE",
        warehouse="RENTAL_WH",
        database="RENTAL",
        schema="RAW",
    )


def replace_table(connection, df: pd.DataFrame, table: str) -> int:
    """Load a DataFrame and replace the whole table. Returns the rows now in Snowflake."""
    # Upper case, because Snowflake turns names without quotes into upper case
    df = df.rename(columns=str.upper)
    write_pandas(connection, df, table.upper(), auto_create_table=True, overwrite=True)
    with connection.cursor() as cursor:
        return cursor.execute(f"SELECT count(*) FROM {table.upper()}").fetchone()[0]
