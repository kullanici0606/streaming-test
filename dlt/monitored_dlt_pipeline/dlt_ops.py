"""Run history for dlt pipelines, stored in Postgres tables (schema dlt_ops).

OpsTraceCollector is a dlt progress collector: pass it as `progress=` to dlt.pipeline(). It logs
progress like LogCollector and, when a run ends (success or failure), writes one row to
dlt_ops.pipeline_runs and one row per table to dlt_ops.pipeline_run_tables.

- Works with any destination (Iceberg, Postgres, ...): it writes with its own connection.
- Works inside Airflow's PipelineTasksGroup, which copies the pipeline's collector into each task.
- dlt calls it inside suppress_and_warn, so a failing write never fails the pipeline.

Connection: [dlt_ops] credentials in .dlt/secrets.toml, or env DLT_OPS__CREDENTIALS.
"""

from __future__ import annotations

import os
import time
from typing import Any, Optional

import dlt
from dlt.common import logger
from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.common.json import json
from dlt.common.runtime.collector import LogCollector

DDL = """
CREATE SCHEMA IF NOT EXISTS dlt_ops;
CREATE TABLE IF NOT EXISTS dlt_ops.pipeline_runs (
    run_id        text PRIMARY KEY,          -- dlt trace transaction_id
    pipeline_name text NOT NULL,
    dataset_name  text,
    destination   text,
    status        text NOT NULL,             -- success | failed
    failed_step   text,                      -- extract | normalize | load
    error         text,
    started_at    timestamptz NOT NULL,
    finished_at   timestamptz,
    duration_s    double precision,
    extract_s     double precision,
    normalize_s   double precision,
    load_s        double precision,
    rows_loaded   bigint,
    load_ids      text[],
    dag_id        text,
    dag_run_id    text,
    task_id       text,
    try_number    int,
    trace         jsonb                      -- full dlt trace; dlt strips secret values
);
CREATE INDEX IF NOT EXISTS pipeline_runs_pipeline_started
    ON dlt_ops.pipeline_runs (pipeline_name, started_at DESC);
CREATE TABLE IF NOT EXISTS dlt_ops.pipeline_run_tables (
    run_id     text NOT NULL REFERENCES dlt_ops.pipeline_runs ON DELETE CASCADE,
    table_name text NOT NULL,
    rows       bigint,
    PRIMARY KEY (run_id, table_name)
);
"""

INSERT_RUN = """
INSERT INTO dlt_ops.pipeline_runs VALUES (
    %(run_id)s, %(pipeline_name)s, %(dataset_name)s, %(destination)s, %(status)s, %(failed_step)s,
    %(error)s, %(started_at)s, %(finished_at)s, %(duration_s)s, %(extract_s)s, %(normalize_s)s,
    %(load_s)s, %(rows_loaded)s, %(load_ids)s, %(dag_id)s, %(dag_run_id)s, %(task_id)s,
    %(try_number)s, %(trace)s
) ON CONFLICT (run_id) DO NOTHING
"""


def ops_connection_string() -> Optional[str]:
    """[dlt_ops] credentials as a connection string, or None if not configured."""
    creds = dlt.secrets.get("dlt_ops.credentials", ConnectionStringCredentials)
    return creds.to_native_representation() if creds else None


class OpsTraceCollector(LogCollector):
    """LogCollector that also saves each run's trace to Postgres."""

    _ddl_done = False  # per process

    def __init__(self, log_period: float = 30.0, store_full_trace: bool = True, **kwargs: Any) -> None:
        super().__init__(log_period=log_period, logger=kwargs.pop("logger", "dlt_logger"), **kwargs)
        self.store_full_trace = store_full_trace

    def on_end_trace(self, trace: Any, pipeline: Any, send_state: bool) -> None:
        super().on_end_trace(trace, pipeline, send_state)
        try:
            self._save(trace, pipeline)
        except Exception as ex:
            logger.warning(f"dlt_ops: could not save run history: {ex}")

    def _save(self, trace: Any, pipeline: Any) -> None:
        import psycopg2
        from psycopg2.extras import execute_values

        dsn = ops_connection_string()
        if not dsn:
            logger.warning("dlt_ops: [dlt_ops] credentials not set, run history not saved")
            return
        row, tables = _run_row(trace, pipeline, self.store_full_trace)
        conn = psycopg2.connect(dsn, connect_timeout=10, application_name="dlt_ops")
        try:
            with conn, conn.cursor() as cur:
                if not OpsTraceCollector._ddl_done:
                    # parallel Airflow tasks may create the tables at the same moment
                    cur.execute("SELECT pg_advisory_xact_lock(hashtext('dlt_ops_ddl'))")
                    cur.execute(DDL)
                cur.execute(INSERT_RUN, row)
                if tables:
                    execute_values(
                        cur,
                        "INSERT INTO dlt_ops.pipeline_run_tables VALUES %s ON CONFLICT DO NOTHING",
                        [(row["run_id"], t, n) for t, n in tables.items()],
                    )
            OpsTraceCollector._ddl_done = True
        finally:
            conn.close()


def _run_row(trace: Any, pipeline: Any, store_full_trace: bool) -> tuple[dict, dict]:
    seconds = {s.step: (s.finished_at - s.started_at).total_seconds() for s in trace.steps if s.finished_at}
    failed = next((s for s in trace.steps if s.step_exception and s.step != "run"), None)
    failed = failed or next((s for s in trace.steps if s.step_exception), None)

    normalize_info = trace.last_normalize_info
    tables = {
        t: n for t, n in (normalize_info.row_counts.items() if normalize_info else []) if not t.startswith("_dlt")
    }
    load_info = trace.last_load_info
    destination = getattr(pipeline, "destination", None)

    row = {
        "run_id": trace.transaction_id,
        "pipeline_name": pipeline.pipeline_name,
        "dataset_name": pipeline.dataset_name,
        "destination": destination.destination_name if destination else None,
        "status": "failed" if failed else "success",
        "failed_step": failed.step if failed else None,
        "error": failed.step_exception if failed else None,
        "started_at": trace.started_at,
        "finished_at": trace.finished_at,
        "duration_s": (trace.finished_at - trace.started_at).total_seconds() if trace.finished_at else None,
        "extract_s": seconds.get("extract"),
        "normalize_s": seconds.get("normalize"),
        "load_s": seconds.get("load"),
        "rows_loaded": sum(tables.values()) if tables else None,
        "load_ids": list(load_info.loads_ids) if load_info else None,
        "trace": json.dumps(trace.asdict()) if store_full_trace else None,
        **_airflow_context(),
    }
    return row, tables


def _airflow_context() -> dict:
    ctx = {"dag_id": None, "dag_run_id": None, "task_id": None, "try_number": None}
    try:
        from airflow.sdk import get_current_context  # Airflow 3

        ti = get_current_context()["ti"]
        ctx.update(dag_id=ti.dag_id, dag_run_id=ti.run_id, task_id=ti.task_id, try_number=ti.try_number)
    except Exception:  # not running in an Airflow task
        ctx.update(
            dag_id=os.environ.get("AIRFLOW_CTX_DAG_ID"),
            dag_run_id=os.environ.get("AIRFLOW_CTX_DAG_RUN_ID"),
            task_id=os.environ.get("AIRFLOW_CTX_TASK_ID"),
        )
    return ctx


def log_sql_statements(min_ms: float = 0.0) -> None:
    """Log every SQL statement sent through SQLAlchemy, with its duration, to the dlt log.

    Covers sql_database sources (sqlalchemy/pyarrow/pandas backends) and the sqlalchemy
    destination. Not ConnectorX: dlt already logs that query at INFO. Use it to see WHAT is sent,
    not how long reads take: the duration covers execute() only, and table reads are streamed
    (on Postgres a server-side cursor: ~0 ms DECLARE, then FETCH FORWARD <chunk_size> calls).
    Read time is extract_s in dlt_ops.pipeline_runs, or the database's own statistics.
    Call once per process, e.g. at the top of the pipeline module. Needs log_level INFO.
    """
    from sqlalchemy import event
    from sqlalchemy.engine import Engine

    if getattr(log_sql_statements, "installed", False):
        return
    log_sql_statements.installed = True  # type: ignore[attr-defined]

    @event.listens_for(Engine, "before_cursor_execute")
    def _start(conn, cursor, statement, parameters, context, executemany):  # type: ignore[no-untyped-def]
        conn.info.setdefault("dlt_ops_t0", []).append(time.perf_counter())

    @event.listens_for(Engine, "after_cursor_execute")
    def _end(conn, cursor, statement, parameters, context, executemany):  # type: ignore[no-untyped-def]
        ms = (time.perf_counter() - conn.info["dlt_ops_t0"].pop()) * 1000
        if ms >= min_ms:
            sql = " ".join(statement.split())
            logger.info(f"SQL {ms:.0f} ms on {conn.engine.url.host}/{conn.engine.url.database}: {sql[:4000]}")
