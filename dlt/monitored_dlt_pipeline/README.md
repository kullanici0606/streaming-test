# Monitored dlt pipeline (Airflow 3, run history in Postgres)

A small dlt pipeline (synthetic "shop" data into Postgres) showing a deliberately small monitoring
setup for self-run dlt under Airflow 3. Nothing leaves your infrastructure: dlt telemetry is off,
and there is no Slack, Sentry or Prometheus.

Tested with dlt 1.32.0, Postgres 18 and Python 3.14. The DAG file compiles, but it was not run
under Airflow; the per-task path (`pipeline.drop(pipeline_name=...)`, which `PipelineTasksGroup` uses)
was tested.

```
pipeline.py               the pipeline + 3 failure simulations
dlt_ops.py                OpsTraceCollector (run history -> Postgres) and log_sql_statements()
health_check.py           freshness / last-run / volume checks over dlt_ops (any destination)
dags/dag_shop_pipeline.py Airflow 3: the pipeline DAG and a health-check DAG
sql/ops_queries.sql       A: run history queries; B: the SQL dlt sends, per database
.dlt/config.toml          telemetry off, log level, memory knobs, freshness limit
.dlt/secrets.toml.example destination + dlt_ops connection
```

## What is monitored, and where

| Need | How | Where you see it |
|---|---|---|
| Did the run fail, and where? | exception -> Airflow task fails | Airflow UI + `dlt_ops.pipeline_runs` (`failed_step`, `error`, full stack in `trace`) |
| Logs, progress, memory/CPU | `OpsTraceCollector` (a `LogCollector`) at INFO, needs `psutil` | Airflow task log |
| Run history: timings per step, rows per table | `OpsTraceCollector.on_end_trace` | `dlt_ops.pipeline_runs`, `dlt_ops.pipeline_run_tables` |
| Schema changes | stored in the trace | ops query A4 |
| Stopped running / far fewer rows | `health_check.py` as its own DAG | failed task in `dlt_health_check` |
| Which SQL hits the sources/destination | session tags + DB statistics, `log_sql_statements()` | ops queries B1–B5, task log |
| Unexpected columns | `schema_contract={"columns": "freeze"}` | run fails in normalize |

### Why a separate `dlt_ops` table, not dlt's own `_trace`

dlt can store its trace in the destination (`pipeline.run([trace], table_name="_trace")`, or
`PipelineTasksGroup(save_trace_info=True)`). Measured on Postgres, that costs about 0.25–0.35 s
per run and creates **25 nested `_trace*` tables** in every dataset, plus an extra load per run.
On the Iceberg destination these would be extra tables full of small files in the lake. Also, with
`save_load_info=True` too, the helper saves the trace of the `_load_info` load, not of your data
load. It also saves nothing for failed runs.

`OpsTraceCollector` writes one row per run plus one row per table to a single Postgres schema, for
every destination. It records failed runs too, and adds the Airflow dag/run/task ids. Measured cost:
about **6–18 ms per run** including the connection. The stored full trace is about 7–10 KB per run
(compressed jsonb). Set `store_full_trace=False` to keep only the columns.

## Setup & run (local)

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp .dlt/secrets.toml.example .dlt/secrets.toml       # destination + [dlt_ops] credentials
.venv/bin/python pipeline.py                          # tables in dlt_ops are created on first run
.venv/bin/python health_check.py                      # exit 0 = healthy
```

| Command | What happens | In `dlt_ops.pipeline_runs` |
|---|---|---|
| `pipeline.py --simulate schema-drift` | new column `orders.discount_code` | success; ops query A4 shows the column |
| `pipeline.py --simulate contract-violation` | frozen `customers` gets an `ssn` field | failed, `normalize`; package left **pending** |
| `pipeline.py --simulate source-error` | "API" raises HTTP 503 | if a package is still pending: failed in `normalize` again (see runbook 2), else failed in `extract` |

## Airflow 3

- `dags_folder` must be this project root. dlt reads `<dags_folder>/.dlt/`, and the DAG imports `pipeline`.
- Pass `progress=OpsTraceCollector()` to `dlt.pipeline()`. `PipelineTasksGroup` copies it into every
  task, and only installs its own log collector when none is set.
- `wipe_local_data=True` deletes the pipeline's working dir after each task, so `dlt pipeline <name> trace`
  has nothing to show on a worker. `dlt_ops` is where the history lives.
- Each retry attempt inside the helper is its own row (`try_number` is Airflow's).
- Airflow 3 removed SLAs. Deadline Alerts (3.1+, experimental) can cover "not finished by". The health
  check DAG also covers "stopped running" and volume drops.
- Notifications: use Airflow's own (`on_failure_callback`, email, or a notifier). Both DAGs fail a task
  when something is wrong.

## Seeing the SQL

1. **Tag the sessions** in each connection URL. The parameters below were verified to reach the driver:
   - Postgres: `?application_name=dlt_erp`
   - MySQL: `?program_name=dlt_shop`
   - SQL Server: `&APP=dlt_crm`
   - Oracle: `&program=dlt_finance`
2. **Read the database's statistics**, filtered by that tag (ops queries B1–B4):
   - Postgres: `pg_stat_statements`, `pg_stat_activity`
   - MySQL: `performance_schema` digests
   - SQL Server: `sys.dm_exec_query_stats` or Query Store
   - Oracle: `v$sql` / `v$session` (AWR/ASH need the Diagnostics Pack licence)
3. **From Python:** call `dlt_ops.log_sql_statements()` once to log every SQLAlchemy statement, including
   the incremental `WHERE updated_at >= ...`. It shows what is sent, not how long reads take: with the
   pyarrow/sqlalchemy backends a Postgres read is `DECLARE CURSOR` and then `FETCH FORWARD <chunk_size>`.
   ConnectorX queries are logged by dlt itself at INFO.
4. **Iceberg destination:** no SQL. Each load commits one snapshot per table. Check the snapshot summaries
   (B5).

What dlt sends to a Postgres destination on a merge load (captured here): schema checks on
`INFORMATION_SCHEMA`, `CREATE TABLE IF NOT EXISTS` in `<dataset>` and `<dataset>_staging`, an
`INSERT ... VALUES` into staging, then `DELETE ... WHERE EXISTS` + `INSERT ... SELECT` into the
real table, and finally `INSERT INTO _dlt_loads`.

## Profiling a slow run

1. Find the slow step in `dlt_ops.pipeline_runs` (`extract_s` / `normalize_s` / `load_s`, trend: ops query A2).
2. Slow `extract` from SQL: check the source's statistics (B1–B4) for the SELECT/FETCH. Check that the
   incremental cursor column is indexed. Use `backend="pyarrow"` (or `connectorx`), a bigger `chunk_size`,
   and `parallelized=True` per table, or `decompose="parallel-isolated"` in Airflow.
3. Slow `normalize`: with arrow backends and parquet it is mostly a file move. Otherwise add
   `[normalize] workers` and enable file rotation (`[data_writer] file_max_items`).
4. Slow `load`: on Postgres it's the `INSERT`/merge statements (B1). Use `[load] workers` and parquet/csv
   where supported. On Iceberg, look at the snapshot sizes and file counts.
5. Memory: the `Memory usage:` lines in the task log. Lower `[data_writer] buffer_max_items`.
6. For more depth, attach memray to a local run of the slow step. py-spy doesn't support Python 3.14 yet.

## Troubleshooting runbook

- **What failed?** `SELECT * FROM dlt_ops.pipeline_runs ORDER BY started_at DESC LIMIT 5` (A1). For the full
  stack, run A5 with the `run_id`. Locally, `dlt pipeline shop_pipeline trace -v` / `failed-jobs` / `info` also work.
- **Same error on every run, new data ignored:** a failed normalize/load leaves the package **pending**, and
  the next run retries it first. Fix the cause, then `dlt -y pipeline shop_pipeline abort-packages`. Under
  Airflow with `wipe_local_data=True`, pending packages are wiped with the working dir instead.
- **Cursor wrong:** `dlt pipeline shop_pipeline drop orders --state-only`, or `refresh="drop_resources"`.
- **Working dir lost:** `dlt pipeline shop_pipeline sync` restores state from the destination.
- **Config not found:** `dlt pipeline shop_pipeline trace -vv` lists every key it tried. The same
  `resolved_config_values` are in `dlt_ops.pipeline_runs.trace`, with secrets stripped.
