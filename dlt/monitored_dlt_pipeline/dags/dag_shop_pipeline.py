"""Airflow 3 DAGs: shop_pipeline with run history in dlt_ops, and a health check over dlt_ops.

Airflow's dags_folder must be the project root (this folder), so that dlt finds .dlt/ and
`pipeline`, `dlt_ops` and `health_check` import. Secrets come from env vars on the workers:
DESTINATION__POSTGRES__CREDENTIALS and DLT_OPS__CREDENTIALS.
"""

from __future__ import annotations

import dlt
from airflow.sdk import dag, task
from dlt.common import pendulum
from dlt.helpers.airflow_helper import PipelineTasksGroup

from dlt_ops import OpsTraceCollector
from pipeline import shop_source


@dag(
    schedule="*/30 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,  # two runs of one pipeline at once corrupt its state
    default_args={"owner": "data", "retries": 0},  # the helper's retry_policy retries the load step
    tags=["dlt"],
)
def shop_pipeline():
    # Create the task group BEFORE dlt.pipeline(): it points dlt at a fresh per-run data dir.
    tasks = PipelineTasksGroup("shop_pipeline", use_data_folder=False, wipe_local_data=True, use_task_logger=True)
    pipeline = dlt.pipeline(
        pipeline_name="shop_pipeline",
        destination="postgres",
        dataset_name="shop",
        # Each task gets a copy of this collector, so every task's run lands in dlt_ops.
        # The local working dir (and `dlt pipeline ... trace`) is wiped after the task; dlt_ops keeps it.
        progress=OpsTraceCollector(log_period=30),
    )
    tasks.add_run(pipeline, shop_source(), decompose="serialize", trigger_rule="all_done", retries=0)


@dag(
    schedule="*/30 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["dlt", "monitoring"],
)
def dlt_health_check():
    @task
    def check_dlt_ops() -> None:
        from health_check import run_checks

        max_age = int(dlt.config.get("dlt_ops.freshness_max_age_minutes") or 1500)
        failed = [r for r in run_checks(max_age) if not r["ok"]]
        for r in failed:
            print(f"FAIL {r['pipeline']} {r['check']}: {r['detail']}")
        if failed:  # a failed task is what Airflow's notifications act on
            raise RuntimeError(f"{len(failed)} dlt health check(s) failed")

    check_dlt_ops()


shop_pipeline()
dlt_health_check()
