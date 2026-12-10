"""Health check over dlt_ops run history. It works for every destination, including Iceberg.

Airflow already fails the task when a run fails. This check catches what Airflow does not show
as a failure: a pipeline that stopped running (DAG paused, scheduler down, import error), or one
that succeeds but loads far fewer rows than usual.

    python health_check.py            # human-readable report, exit 1 if any check fails
    python health_check.py --json

In Airflow, call run_checks() from a @task on its own schedule and raise if anything fails.
"""

from __future__ import annotations

import argparse
import json
import sys

import dlt
import psycopg2

from dlt_ops import ops_connection_string

# Latest run per pipeline, and when it last succeeded.
LAST_RUNS = """
SELECT l.pipeline_name, l.status, l.failed_step, l.error,
       extract(epoch FROM now() - ok.last_ok) / 60 AS minutes_since_success
FROM (SELECT DISTINCT ON (pipeline_name) * FROM dlt_ops.pipeline_runs
      ORDER BY pipeline_name, started_at DESC) l
LEFT JOIN (SELECT pipeline_name, max(finished_at) AS last_ok FROM dlt_ops.pipeline_runs
           WHERE status = 'success' GROUP BY 1) ok USING (pipeline_name)
"""

# Latest successful load per pipeline and table vs the average of the 10 before it.
VOLUME = """
WITH t AS (
    SELECT r.pipeline_name, rt.table_name, rt.rows,
           row_number() OVER (PARTITION BY r.pipeline_name, rt.table_name ORDER BY r.started_at DESC) AS n
    FROM dlt_ops.pipeline_runs r JOIN dlt_ops.pipeline_run_tables rt USING (run_id)
    WHERE r.status = 'success' AND r.started_at > now() - interval '30 days'
)
SELECT pipeline_name, table_name,
       max(rows) FILTER (WHERE n = 1) AS latest,
       (avg(rows) FILTER (WHERE n BETWEEN 2 AND 11))::float8 AS avg_before,
       count(*) FILTER (WHERE n BETWEEN 2 AND 11) AS runs_before
FROM t GROUP BY 1, 2
"""


def run_checks(max_age_min: int, min_volume_ratio: float = 0.2) -> list[dict]:
    results = []
    conn = psycopg2.connect(ops_connection_string(), connect_timeout=10, application_name="dlt_ops_health")
    try:
        with conn.cursor() as cur:
            cur.execute(LAST_RUNS)
            for name, status, step, error, minutes in cur.fetchall():
                results.append({
                    "pipeline": name, "check": "last_run", "ok": status == "success",
                    "detail": "succeeded" if status == "success" else f"failed in {step}: {(error or '')[:300]}",
                })
                results.append({
                    "pipeline": name, "check": "freshness", "ok": minutes is not None and minutes <= max_age_min,
                    "detail": f"last success {minutes:.0f} min ago (limit {max_age_min})"
                    if minutes is not None else "never succeeded",
                })
            cur.execute(VOLUME)
            for name, table, latest, avg_before, runs_before in cur.fetchall():
                # Incremental loads are often small, so only judge tables with history and real volume.
                if runs_before >= 3 and avg_before and avg_before >= 100:
                    results.append({
                        "pipeline": name, "check": f"volume:{table}", "ok": latest >= min_volume_ratio * avg_before,
                        "detail": f"latest {latest} rows vs avg {avg_before:.0f}",
                    })
    finally:
        conn.close()
    return results


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()

    max_age = int(dlt.config.get("dlt_ops.freshness_max_age_minutes") or 1500)
    results = run_checks(max_age)
    if args.json:
        print(json.dumps(results, indent=2))
    else:
        for r in results:
            print(f"[{'OK ' if r['ok'] else 'FAIL'}] {r['pipeline']:<20} {r['check']:<18} {r['detail']}")
    return 1 if any(not r["ok"] for r in results) else 0


if __name__ == "__main__":
    sys.exit(main())
