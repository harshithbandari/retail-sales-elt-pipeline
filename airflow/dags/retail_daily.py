"""Deploy only after installing cloud requirements and configuring cloud credentials."""
from datetime import datetime, timedelta, timezone
import os
import subprocess

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from retail_elt.cloud import load_cloud_batch

@dag(
    dag_id="retail_daily_elt",
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["portfolio", "retail", "snowflake"],
)
def retail_daily_elt():
    @task
    def load():
        day = get_current_context()["data_interval_start"].date().isoformat()
        load_cloud_batch(day)

    @task
    def transform():
        project = os.environ["RETAIL_DBT_PROJECT_DIR"]
        subprocess.run(["dbt", "build", "--project-dir", project,
                        "--profiles-dir", project, "--target", "cloud"], check=True)

    load() >> transform()

retail_daily_elt()
