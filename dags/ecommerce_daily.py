"""Daily pipeline: load one day of orders, then rebuild and test the dbt models.

Each run handles the day Airflow gives it as {{ ds }} (the logical date), so
re-running or back-filling a day is safe: the load is an idempotent upsert.
"""

from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

# The pipeline code and its own virtualenv inside the Airflow container
PIPELINE = "/opt/pipeline"
VENV_BIN = "/home/airflow/pipeline-venv/bin"


@dag(
    dag_id="ecommerce_daily",
    schedule="@daily",
    start_date=datetime(2016, 9, 4, tzinfo=UTC), # first day in the Olist data
    end_date=datetime(2018, 10, 17, tzinfo=UTC), # last day in the Olist data
    # catchup=False: unpausing does NOT start ~770 runs at once on a laptop.
    # Fill history on purpose with `airflow backfill create` instead.
    catchup=False,
    max_active_runs=1,                 # one day at a time, never two writers
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["ecommerce"],
)
def ecommerce_daily():
    load_orders = BashOperator(
        task_id="load_orders",
        bash_command=f"cd {PIPELINE} && {VENV_BIN}/python -m ingest.run --date {{{{ ds }}}}",
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {PIPELINE}/dbt && {VENV_BIN}/dbt build --profiles-dir .",
        # dbt rebuilds the SAME views for every day. Two at once race on
        # "create view" and one fails. A backfill runs several days in
        # parallel, so limit this task to one at a time across all runs.
        max_active_tis_per_dag=1,
    )

    load_orders >> dbt_build


ecommerce_daily()
