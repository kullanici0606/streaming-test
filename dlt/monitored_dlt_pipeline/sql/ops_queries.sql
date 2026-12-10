-- Ops queries. Part A runs on the dlt_ops Postgres; part B on each source/destination database.

-- ===================== A. Run history (dlt_ops) =====================

-- A1. Recent runs, failures first in mind: status, failing step, error, step timings
SELECT pipeline_name, started_at, status, failed_step, left(error, 200) AS error,
       round(duration_s::numeric, 1) AS total_s, round(extract_s::numeric, 1) AS extract_s,
       round(normalize_s::numeric, 1) AS normalize_s, round(load_s::numeric, 1) AS load_s,
       rows_loaded, dag_run_id, task_id, try_number
FROM dlt_ops.pipeline_runs ORDER BY started_at DESC LIMIT 50;

-- A2. Runs getting slower: daily median duration per step over the last 30 days
SELECT pipeline_name, started_at::date AS day, count(*) AS runs,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY extract_s)   AS p50_extract_s,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY normalize_s) AS p50_normalize_s,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY load_s)      AS p50_load_s
FROM dlt_ops.pipeline_runs
WHERE status = 'success' AND started_at > now() - interval '30 days'
GROUP BY 1, 2 ORDER BY 1, 2 DESC;

-- A3. Rows per table per run (volume trend)
SELECT r.pipeline_name, r.started_at, t.table_name, t.rows
FROM dlt_ops.pipeline_runs r JOIN dlt_ops.pipeline_run_tables t USING (run_id)
ORDER BY r.started_at DESC, t.table_name LIMIT 100;

-- A4. Schema changes (new tables/columns) per run, from the stored trace
SELECT r.pipeline_name, r.started_at, t->>'name' AS table_name,
       string_agg(DISTINCT c->>'name', ', ') AS changed_columns
FROM dlt_ops.pipeline_runs r,
     jsonb_path_query(r.trace, '$.steps[*] ? (@.step == "load").step_info.load_packages[*].tables[*]') t,
     jsonb_array_elements(t->'columns') c
WHERE t->>'name' NOT LIKE '\_dlt%' AND c->>'name' NOT LIKE '\_dlt%'
GROUP BY 1, 2, 3 ORDER BY 2 DESC;

-- A5. Full exception stack of a failed run (dlt keeps it in the trace)
SELECT jsonb_pretty(s->'exception_traces')
FROM dlt_ops.pipeline_runs r, jsonb_array_elements(r.trace->'steps') s
WHERE r.run_id = :'run_id' AND s->>'step_exception' IS NOT NULL;

-- A6. Retention (run from a housekeeping task; table rows are deleted by cascade)
-- DELETE FROM dlt_ops.pipeline_runs WHERE started_at < now() - interval '180 days';

-- ===================== B. The SQL dlt sends, seen from each database =====================
-- Tag dlt's sessions in the connection URL so they can be filtered (verified with SQLAlchemy 2.1):
--   Postgres  ...?application_name=dlt_erp                 -> pg_stat_activity.application_name, log %a
--   MySQL     ...?program_name=dlt_shop                    -> performance_schema.session_connect_attrs
--   MSSQL     ...&APP=dlt_crm                              -> sys.dm_exec_sessions.program_name
--   Oracle    ...?service_name=FINPDB&program=dlt_finance  -> v$session.program

-- B1. Postgres (source and destination): needs the pg_stat_statements extension
SELECT calls, round(total_exec_time) AS total_ms, round(mean_exec_time) AS mean_ms, rows,
       shared_blks_read, left(query, 300) AS query
FROM pg_stat_statements
WHERE query ILIKE '%orders%'            -- or join pg_roles on userid for the loader user
ORDER BY total_exec_time DESC LIMIT 20;
-- Running now:
SELECT pid, application_name, state, now() - query_start AS running_for, wait_event, left(query, 300)
FROM pg_stat_activity WHERE application_name LIKE 'dlt%';
-- Every statement with its client: log_min_duration_statement = 0 (or e.g. 1000 ms) and
-- log_line_prefix = '%m [%p] %a %u@%d ' in postgresql.conf. Plan of a slow query: auto_explain.

-- B2. MySQL: performance_schema digests (on by default in 8.x)
SELECT COUNT_STAR AS calls, ROUND(SUM_TIMER_WAIT / 1e9) AS total_ms, ROUND(AVG_TIMER_WAIT / 1e9) AS mean_ms,
       SUM_ROWS_SENT AS rows_sent, SUM_ROWS_EXAMINED AS rows_examined, LEFT(DIGEST_TEXT, 300) AS query
FROM performance_schema.events_statements_summary_by_digest
WHERE SCHEMA_NAME = 'shop' ORDER BY SUM_TIMER_WAIT DESC LIMIT 20;
-- Sessions of the dlt client:
SELECT t.PROCESSLIST_ID, t.PROCESSLIST_TIME AS seconds, LEFT(t.PROCESSLIST_INFO, 300) AS query
FROM performance_schema.threads t
JOIN performance_schema.session_connect_attrs a ON a.PROCESSLIST_ID = t.PROCESSLIST_ID
WHERE a.ATTR_NAME = 'program_name' AND a.ATTR_VALUE LIKE 'dlt%';

-- B3. SQL Server: plan cache (or Query Store, which survives restarts)
SELECT TOP 20 qs.execution_count AS calls, qs.total_elapsed_time / 1000 AS total_ms,
       qs.total_elapsed_time / qs.execution_count / 1000 AS mean_ms, qs.total_rows AS rows,
       qs.total_logical_reads, LEFT(st.text, 300) AS query
FROM sys.dm_exec_query_stats qs CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) st
WHERE st.text LIKE '%orders%' ORDER BY qs.total_elapsed_time DESC;
-- Running now, by the APP tag:
SELECT s.session_id, s.program_name, r.status, r.total_elapsed_time / 1000 AS ms, r.wait_type,
       LEFT(t.text, 300) AS query
FROM sys.dm_exec_sessions s JOIN sys.dm_exec_requests r ON r.session_id = s.session_id
CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t WHERE s.program_name LIKE 'dlt%';

-- B4. Oracle: shared pool (v$sql needs SELECT_CATALOG_ROLE or a grant from the DBA).
-- AWR/ASH views (dba_hist_*, v$active_session_history) need the Diagnostics Pack licence.
SELECT executions, ROUND(elapsed_time / 1000) AS total_ms,
       ROUND(elapsed_time / NULLIF(executions, 0) / 1000) AS mean_ms, rows_processed,
       buffer_gets, disk_reads, sql_id, SUBSTR(sql_text, 1, 300) AS query
FROM v$sql WHERE parsing_schema_name = 'LOADER' ORDER BY elapsed_time DESC FETCH FIRST 20 ROWS ONLY;
-- Running now, by the program tag:
SELECT s.sid, s.program, s.status, s.last_call_et AS seconds, s.event, q.sql_id, SUBSTR(q.sql_text, 1, 300)
FROM v$session s LEFT JOIN v$sql q ON q.sql_id = s.sql_id AND q.child_number = s.sql_child_number
WHERE s.program LIKE 'dlt%';
-- Plan of a slow one: SELECT * FROM table(DBMS_XPLAN.DISPLAY_CURSOR('<sql_id>'));

-- B5. Iceberg destination: there is no SQL. Each load is one commit (snapshot) per table.
-- Read the snapshot summaries with pyiceberg, e.g.
--   catalog.load_table("erp.orders").inspect.snapshots()   -> added-records, added-files-size, ...
-- or with the engine that reads the lake (Trino/Spark): SELECT * FROM "orders$snapshots".
