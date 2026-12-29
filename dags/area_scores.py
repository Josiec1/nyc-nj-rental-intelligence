"""Build and test the dbt models in Snowflake, and show the scores.

Runs by itself each time snowflake_load finishes. dbt build runs every model and its
tests in order, and stops before a model whose input failed a test.
"""

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Asset, dag, task

from include import snowflake_db

DBT_DIR = Path(__file__).parents[1] / "dbt"
DBT = os.environ.get("DBT_BIN", "/home/airflow/dbt_venv/bin/dbt")

REPORTS = {
    "Ten best scores": """
        SELECT overall_rank, area_name, county_or_borough, state, overall_score,
               affordability_score, safety_score, stability_score, rent
        FROM ANALYTICS.AREA_SCORES WHERE overall_rank <= 10 ORDER BY overall_rank""",
    "Ten lowest scores": """
        SELECT overall_rank, area_name, county_or_borough, state, overall_score,
               affordability_score, safety_score, stability_score, rent
        FROM ANALYTICS.AREA_SCORES ORDER BY overall_rank DESC NULLS LAST LIMIT 10""",
    "Areas with a score": """
        SELECT state, count(*) AS areas, count(overall_score) AS scored
        FROM ANALYTICS.AREA_SCORES GROUP BY state ORDER BY state""",
    "Why the others have none": """
        SELECT state, not_scored_reason, count(*) AS areas
        FROM ANALYTICS.AREA_SCORES WHERE overall_score IS NULL
        GROUP BY state, not_scored_reason ORDER BY state, areas DESC""",
}


@dag(
    schedule=[Asset("snowflake_raw")],
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["dbt", "snowflake"],
    doc_md=__doc__,
)
def area_scores():
    dbt_build = BashOperator(
        task_id="dbt_build",
        # PYTHONPATH points to Airflow's folder, which dbt must not import from
        bash_command=(
            f"cd {DBT_DIR} && env -u PYTHONPATH {DBT} --no-use-colors build --profiles-dir ."
        ),
    )

    @task
    def report() -> None:
        with snowflake_db.connect() as connection:
            for title, sql in REPORTS.items():
                table = connection.cursor().execute(sql).fetch_pandas_all()
                print(f"\n{title}\n{table.to_string(index=False)}")

    dbt_build >> report()


area_scores()
