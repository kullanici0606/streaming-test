# Monitoring & troubleshooting self-run dlt (dltHub) pipelines

Research date: 2026-11-26. Covers the open-source `dlt` library when you run it yourself
(laptop, VM, cron, Airflow/Dagster/Prefect), not the hosted dltHub platform.

> Warning: search results for "DLT" mix in **Databricks Delta Live Tables**, which is a different
> product. Also, CLI names have changed between versions. Check every command against
> `dlt --version` and `dlt pipeline --help`.

---

## 1. The tools people use

| Layer | What it gives you | How |
|---|---|---|
| Python logging | Step progress, warnings, errors | logger named `dlt`; `[runtime] log_level`, JSON format option |
| Progress collectors | Live rows/s, memory, CPU | `progress="log" \| "tqdm" \| "enlighten" \| "alive_progress"` |
| `load_info` / `last_trace` | Per-run status, per-job errors, timings, row counts | returned by `pipeline.run()`, `pipeline.last_trace` |
| Exceptions | Which step failed and why | `PipelineStepFailed` |
| Metadata tables in the destination | Run history, freshness, partial-load detection | `_dlt_loads`, `_dlt_load_id` column, optional `_trace` tables |
| CLI | Inspect state, packages, failed jobs, reset things | `dlt pipeline <name> info / trace / load-package / failed-jobs / drop / sync` |
| Local dashboard | Web UI for state, schema, traces, exceptions, run history, data | `dlt dashboard` / `dlt pipeline <name> show` (newer: `dlthub local show`) — marimo app on localhost |
| Error tracking | Exceptions pushed to Sentry | `[runtime] sentry_dsn` + `pip install sentry-sdk` |
| Alerts | Slack messages on failure or schema change | `[runtime] slack_incoming_hook` + `dlt.common.runtime.slack.send_slack_message` |
| Orchestrator | Scheduling, retries, logs UI | Airflow (`PipelineTasksGroup`), Dagster (`dagster-dlt`), Prefect, or cron + heartbeat |

## 2. Logging

```toml
# .dlt/config.toml
[runtime]
log_level = "INFO"        # default WARNING. INFO for diagnosing problems. Avoid DEBUG in prod.
# log_format = "JSON"     # structured logs for Loki/ELK/CloudWatch etc.
```
Or use env vars: `RUNTIME__LOG_LEVEL=INFO`.
`dlt` uses a standard Python logger called `dlt`, so you can attach file, rotating or JSON handlers.

## 3. Progress, memory & CPU while it runs

```python
pipeline = dlt.pipeline("my_pipe", destination="duckdb", progress="log")
# or a configured collector, e.g. log every 60s into an Airflow task logger:
from dlt.common.runtime.collector import LogCollector
pipeline = dlt.pipeline(..., progress=LogCollector(log_period=60, logger=task_logger))
```
- The `log` collector can include **memory and CPU stats** (`dump_system_stats`). People use it to
  catch OOMs during extract and normalize.
- Under Airflow, one practitioner reported that `tqdm` doesn't stream into task logs and switched
  to `enlighten` or `log`.
- Memory troubleshooting: GitHub issue #2221 shows a version upgrade raising extract memory from
  under 1 GB to over 8 GB. People tune it with `buffer_max_items`, `file_max_items/bytes` and worker
  counts in `[extract]`, `[normalize]` and `[load]`. When upgrades are involved, pin versions.

## 4. Inspecting runs in code

```python
load_info = pipeline.run(source)
print(load_info)                       # packages, jobs, failed-job error messages
load_info.raise_on_failed_jobs()       # fail loudly (newer versions fail by default)

trace = pipeline.last_trace            # step timings, row counts per table, config resolution
print(trace)

# persist history alongside data (credentials are stripped):
pipeline.run([load_info], table_name="_load_info")
pipeline.run([pipeline.last_trace], table_name="_trace")
```
Row counts per table per load end up in `_trace__steps__extract_info__table_metrics`.

Exceptions: catch `PipelineStepFailed`. It tells you which step (extract, normalize or load)
failed, and you can then retry with your orchestrator or `tenacity`.

## 5. Monitoring from the destination (SQL)

- `_dlt_loads`: one row per load (`load_id`, `schema_name`, `status`, `inserted_at`).
  - **Freshness check**: `SELECT max(inserted_at) FROM _dlt_loads WHERE status = 0`.
  - **Partial loads** (destinations without transactions): rows whose `_dlt_load_id` is not in `_dlt_loads`.
- Every data row has `_dlt_load_id`, so you can join back to the exact run.
- dltHub blogs show patterns for **schema-change detection** (`_dlt_version` table and schema
  update in `load_info`) and freshness auditing.
- dbt users point dbt tests or **Elementary** at these tables to get anomaly and freshness alerts.
  That pairing is a community pattern, not an official integration.

## 6. CLI troubleshooting toolkit

```bash
dlt pipeline --list-pipelines              # what's in ~/.dlt/pipelines
dlt pipeline <name> info                   # state, schemas, pending packages
dlt pipeline -vv <name> trace              # last run: config resolution, step timing, errors
dlt pipeline -v <name> load-package [id]   # package state, per-job info, destination errors
dlt pipeline <name> failed-jobs            # scan all packages for failed jobs
dlt pipeline <name> schema                 # current inferred schema
dlt pipeline <name> show                   # open local dashboard for this pipeline

# recovery
dlt pipeline <name> drop-pending-packages  # clear stuck extracted/normalized/partial packages
dlt pipeline <name> drop <resource>        # drop tables + state of a resource
dlt pipeline <name> drop --state-only      # reset incremental state, keep tables
dlt pipeline <name> sync                   # rebuild local working dir from destination state
```
Files on disk are useful when the CLI isn't enough:
`~/.dlt/pipelines/<name>/load/loaded/<load_id>/{completed_jobs,failed_jobs}/`
You can open the failed job file to see the exact data the destination rejected.

In code, `pipeline.run(..., refresh="drop_sources" | "drop_resources" | "drop_data")` gives
controlled resets.

**Common issue types and the first thing to check:**
- *Config/credentials not found* → `dlt pipeline -vv <name> trace` shows every location it looked
  in (env var names like `SOURCES__X__API_KEY`, `secrets.toml`, etc.).
- *Pipeline "stuck" or re-loading the same package* → pending packages: `info`, then `drop-pending-packages`.
- *Incremental not picking up / reloading everything* → state: `info`, `drop --state-only`, or
  `sync` when the local working dir was lost (common in ephemeral containers and CI).
- *Destination rejects rows* → `failed-jobs` and the failed job file. Check schema contracts and type variants (`__v_text` columns).
- *OOM* → `progress="log"` for memory stats, then reduce buffer and file sizes and the number of
  parallel workers.

## 7. Local dashboard (marimo)

- `dlt dashboard` (all local pipelines) or `dlt pipeline <name> show`. Recent dltHub versions name
  it `dlthub local show`.
- It shows pipeline state, schema, load metrics, **traces and exceptions, run history**, and lets
  you query loaded data.
- `--edit` copies the notebook (`dlt_dashboard.py`) locally so you can customise it with
  `marimo edit`. People use this to build their own ops views.
- Caveat: it runs as a separate process. It won't see credentials defined in Python code, so run
  it from the pipeline folder or put creds in `~/.dlt/`.
- The older Streamlit `dlt pipeline <name> show` app was replaced by this.

## 8. Alerts

- **Slack**: put `slack_incoming_hook` in `[runtime]`, then call
  `send_slack_message(pipeline.runtime_config.slack_incoming_hook, msg)` in an `except` block
  or when `load_info` reports schema changes.
- **Sentry**: set `sentry_dsn` and install `sentry-sdk`. It sends pipeline exceptions automatically.
  This is opt-in.
- **Heartbeat / dead-man's switch** (Healthchecks.io self-hosted, Cronitor, Uptime Kuma, etc.) for
  cron-run pipelines. It catches *silent* non-runs that logs never show.
- Orchestrator-native alerts (Airflow `on_failure_callback`, Dagster sensors, Prefect automations).

## 9. Metrics stacks (Prometheus / Grafana / Datadog / OTel)

I found **no native dlt exporter** for any of these. What people do:
- Push numbers from `load_info` and `last_trace` (rows per table, durations, failed jobs) with
  `prometheus_client` (Pushgateway for batch jobs) or the OpenTelemetry SDK, in a few lines after
  `pipeline.run()`.
- Or send JSON logs (`log_format`) to Loki or ELK and build Grafana panels on top.
- Or simply build Grafana and Metabase dashboards on the `_dlt_loads` and `_trace` tables in the
  warehouse.

## 10. Orchestrators (where most "local" deployments end up)

- **Airflow**: `dlt.helpers.airflow_helper.PipelineTasksGroup`, with one task per resource if you
  want. The Airflow UI gives logs and retries. Use the `log` or `enlighten` collector for live logs.
  Self-hosting Airflow takes real operational effort.
- **Dagster**: the `dagster-dlt` integration maps resources to assets, so Dagster's UI shows
  materializations, lineage and run logs. People cite it as the nicest observability for dlt.
- **Prefect**: dltHub documents a Prefect integration for flows, retries and the UI.
- **Plain cron or systemd**: add logging to a file, `progress="log"`, the persisted `_trace`
  table, a heartbeat ping and a Slack call in `except`.

## 11. Privacy note: dlt's own telemetry

dlt sends **anonymous usage telemetry** to dltHub by default. Sentry is off by default. To keep
everything local:
```bash
dlt telemetry                       # show status
dlt --disable-telemetry             # disable for this machine and project
```
```toml
[runtime]
dlthub_telemetry = false
# enable_runtime_trace = false      # disables ALL tracing incl. telemetry and Sentry
```

## Gaps in the research

- I couldn't find substantive Reddit or r/dataengineering first-hand threads through search. Most
  material is official docs, dltHub blogs, GitHub issues and a few practitioner blogs. The dlt
  Slack community is where much real troubleshooting happens, but it isn't indexed.

## Sources
- https://dlthub.com/docs/running-in-production/monitoring
- https://dlthub.com/docs/running-in-production/tracing
- https://dlthub.com/docs/running-in-production/alerting
- https://dlthub.com/docs/running-in-production/running
- https://dlthub.com/docs/general-usage/dashboard
- https://dlthub.com/docs/hub/ingestion/dashboard
- https://dlthub.com/docs/devel/general-usage/pipeline
- https://dlthub.com/docs/api_reference/dlt/common/runtime/collector
- https://dlthub.com/docs/general-usage/state
- https://dlthub.com/docs/general-usage/data-quality-lifecycle
- https://dlthub.com/blog/schema-monitoring-with-metadata
- https://dlthub.com/blog/auditing-data-freshness-with-dlt
- https://dlthub.com/blog/dlt-data-lineage
- https://dlthub.com/docs/reference/telemetry
- https://dlthub.com/docs/hub/production/prefect-integration
- https://github.com/dlt-hub/dlt/issues/2221
- https://staedi.github.io/posts/enlighten
- https://skillsmp.com/skills/dlt-hub-dlthub-ai-workbench-workbench-rest-api-pipeline-skills-debug-pipeline-skill-md
- https://www.mintlify.com/dlt-hub/dlt/cli/pipeline
- https://glsdown.github.io/modern-data-stack-build/maintain/8-troubleshooting/
- https://www.modern-datatools.com/compare/airflow-vs-dlthub
