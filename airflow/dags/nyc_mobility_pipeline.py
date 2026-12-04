"""
### NYC Mobility Lakehouse: daily pipeline

`ingest (API + batch) -> bronze -> silver (+ quality) -> dbt gold -> Power BI refresh`,
with a cost report at the end of every run.

| Setting | Why |
|---|---|
| `max_active_runs=1` | ingestion watermarks assume a single writer per source |
| retries with exponential backoff | transient API / cluster failures heal without paging anyone |
| short-circuit on "no new data" | no Spark cluster is started when nothing landed |
| `MOBILITY_EXECUTION_MODE` | `local`: Spark in the worker; `databricks`: job clusters |

OpenLineage events are emitted by the Airflow provider, the Spark listener and dbt, so
Marquez shows lineage from the public APIs down to the Power BI tables.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset, TaskGroup, task

EXECUTION_MODE = os.environ.get("MOBILITY_EXECUTION_MODE", "local")  # local | databricks
PROJECT_DIR = os.environ.get("MOBILITY_PROJECT_DIR", "/opt/project")
DBT_BIN = os.environ.get("DBT_BIN", "/opt/dbt-venv/bin/dbt")
DBT_TARGET = "databricks" if EXECUTION_MODE == "databricks" else "local"
DATABRICKS_CONN_ID = "databricks_default"
# Retries per task (CI lowers this so a broken task fails fast instead of backing off ~1h)
RETRIES = int(os.environ.get("MOBILITY_TASK_RETRIES", "3"))

GOLD_ASSETS = [
    Asset(f"mobility://gold/{name}")
    for name in ["fct_daily_mobility_by_borough", "fct_mobility_hourly_citywide",
                 "fct_taxi_trips_hourly", "fct_subway_ridership_hourly"]
]


def notify_failure(context) -> None:
    from mobility.notify import send_alert

    ti = context["ti"]
    send_alert(
        f"Airflow task failed: {ti.dag_id}.{ti.task_id}",
        f"Run `{context['run_id']}`, try {ti.try_number}. Logs: {ti.log_url}",
        severity="critical",
    )


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": RETRIES,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(hours=2),
    "on_failure_callback": notify_failure,
}


def spark_cli(task_id: str, args: str, **kwargs) -> BashOperator:
    """Local mode: run a Spark step in the worker. The `spark_local` pool (1 slot)
    serialises Spark steps because the embedded Derby metastore is single-process."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {PROJECT_DIR} && mobility --run-id '{{{{ run_id }}}}' {args}",
        pool="spark_local",
        **kwargs,
    )


def databricks_job(task_id: str, job_name: str, **kwargs):
    """Databricks mode: trigger a job defined in the asset bundle (databricks/resources).
    One job run = one job cluster shared by all its tasks, on spot instances."""
    from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

    return DatabricksRunNowOperator(
        task_id=task_id,
        databricks_conn_id=DATABRICKS_CONN_ID,
        job_name=job_name,
        job_parameters={"run_id": "{{ run_id }}"},
        wait_for_termination=True,
        **kwargs,
    )


def dbt(task_id: str, command: str, **kwargs) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=(
            f"cd {PROJECT_DIR}/dbt && {DBT_BIN} deps --quiet && "
            f"{DBT_BIN} {command} --target {DBT_TARGET} --profiles-dir ."
        ),
        env={"DBT_TARGET": DBT_TARGET},
        append_env=True,
        **({"pool": "spark_local"} if EXECUTION_MODE == "local" else {}),
        **kwargs,
    )


with DAG(
    dag_id="nyc_mobility_lakehouse",
    description="NYC subway, taxi and weather lakehouse: ingest -> bronze -> silver -> gold",
    schedule="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=6),
    default_args=DEFAULT_ARGS,
    doc_md=__doc__,
    tags=["lakehouse", "nyc-mobility", "medallion"],
) as dag:

    with TaskGroup("ingest", tooltip="APIs + batch files -> raw zone") as ingest:

        def _ingest(source: str, run_id: str) -> dict:
            from mobility.ingestion import mta_ridership, tlc_batch, weather
            from mobility.ingestion.base import IngestContext
            from mobility.logging_utils import configure_logging, run_context

            configure_logging()
            module = {"mta": mta_ridership, "weather": weather, "tlc": tlc_batch}[source]
            with run_context(run_id):
                return module.ingest(IngestContext.from_env(run_id=run_id)).to_dict()

        api_retries = RETRIES + 2 if RETRIES else 0  # public APIs get extra attempts

        @task(retries=api_retries, retry_delay=timedelta(minutes=1))
        def ingest_mta_ridership(run_id=None) -> dict:
            return _ingest("mta", run_id)

        @task(retries=api_retries, retry_delay=timedelta(minutes=1))
        def ingest_weather(run_id=None) -> dict:
            return _ingest("weather", run_id)

        @task(execution_timeout=timedelta(hours=1))
        def ingest_tlc_trips(run_id=None) -> dict:
            return _ingest("tlc", run_id)

        results = [ingest_mta_ridership(), ingest_weather(), ingest_tlc_trips()]

    @task.short_circuit(ignore_downstream_trigger_rules=False)
    def has_new_data(results: list[dict]) -> bool:
        loaded = [r["source"] for r in results if r["status"] == "loaded" and r["records"] > 0]
        print(f"Sources with new data: {loaded or 'none'}")
        return bool(loaded)

    gate = has_new_data(results)

    if EXECUTION_MODE == "databricks":
        transform = databricks_job("spark_bronze_silver", "nyc-mobility-spark")
        gate >> transform
        transform_end = transform
    else:
        with TaskGroup("bronze", tooltip="raw files -> Delta (Auto Loader / file stream)"):
            bronze = spark_cli("bronze_all", "bronze --source all")
        with TaskGroup("silver", tooltip="cleanse, quality-check, MERGE"):
            silver_steps = [
                spark_cli(f"silver_{name}", f"silver --source {name}")
                for name in ["taxi_zones", "subway_ridership_hourly", "weather_hourly",
                             "taxi_trips"]
            ]
        gate >> bronze
        prev = bronze
        for step in silver_steps:  # serial: one Spark process at a time locally
            prev >> step
            prev = step
        transform_end = prev

    with TaskGroup("gold", tooltip="dbt models + tests") as gold:
        freshness = dbt("source_freshness", "source freshness")
        build = dbt("dbt_build", "build --exclude tag:ops", outlets=GOLD_ASSETS)
        build_ops = dbt("dbt_build_ops", "build --select tag:ops", trigger_rule="all_done")
        freshness >> build >> build_ops

    @task(retries=min(RETRIES, 2))
    def refresh_powerbi() -> str:
        from mobility.logging_utils import configure_logging
        from mobility.publish.powerbi import refresh_dataset

        configure_logging()
        return refresh_dataset()

    if EXECUTION_MODE == "databricks":
        cost_report = databricks_job("cost_report", "nyc-mobility-ops", trigger_rule="all_done",
                                     retries=min(RETRIES, 1))
    else:
        cost_report = spark_cli("cost_report", "cost-report", trigger_rule="all_done",
                                retries=min(RETRIES, 1))

    transform_end >> freshness
    build >> refresh_powerbi()
    build_ops >> cost_report


with DAG(
    dag_id="nyc_mobility_maintenance",
    description="Weekly OPTIMIZE / Z-ORDER / VACUUM of bronze and silver Delta tables",
    schedule="0 3 * * 0",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "maintenance"],
) as maintenance_dag:
    if EXECUTION_MODE == "databricks":
        databricks_job("optimize_vacuum", "nyc-mobility-maintenance")
    else:
        spark_cli("optimize_vacuum", "maintain")
