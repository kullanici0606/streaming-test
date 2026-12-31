# migval: Oracle → Iceberg migration validator

`migval` compares an Oracle table with its migrated Apache Iceberg copy, which it queries through
**StarRocks** (external Iceberg catalog). It runs layered checks (schema → counts → column profiles →
bucket fingerprints → row diff → key integrity → business KPIs) and writes a JSON and Markdown report.
The exit code is meant to be used as a pipeline gate.

The process and acceptance criteria are described in [`../MIGRATION_GUIDELINES.md`](../MIGRATION_GUIDELINES.md).

## Install

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"        # oracledb (thin mode, no Instant Client needed), PyMySQL, PyYAML
pytest                         # unit + end-to-end tests with SQLite fakes, no DB needed
```

## Quick start

```bash
cp config/tables.example.yaml config/tables.yaml   # edit connections + tables
export ORACLE_PASSWORD=... STARROCKS_PASSWORD=...

migval ping -c config/tables.yaml                    # check both connections
migval list -c config/tables.yaml
migval run  -c config/tables.yaml -t orders          # one table
migval run  -c config/tables.yaml                    # all tables
migval run  -c config/tables.yaml -t orders --checks schema,row_count   # quick subset
migval run  -c config/tables.yaml -v                 # log every SQL statement
```

Output: `reports/<YYYYmmdd_HHMMSS>/report.md` (human readable) and `report.json` (complete details,
for archiving or loading into an audit table).

Exit codes: `0` all checks PASS/WARN/SKIP · `1` at least one FAIL or ERROR (or WARN with
`--fail-on-warn`) · `2` configuration or connection error.

## Required privileges

| Side | Privileges |
|---|---|
| Oracle | `SELECT` on the tables, `FLASHBACK` on the tables (for `AS OF SCN`), access to `ALL_TAB_COLUMNS`, `ALL_TAB_COMMENTS` and `ALL_COL_COMMENTS`. Optional: `SELECT` on `V$DATABASE` or `EXECUTE` on `DBMS_FLASHBACK`, to capture the current SCN automatically. |
| StarRocks | `USAGE` on the Iceberg external catalog, `SELECT` on the tables. |

Pinning a snapshot (`snapshot_id`) uses `FOR VERSION AS OF`, which needs a StarRocks version with
Iceberg time-travel support (3.4+). Without `snapshot_id`, the target is read at the snapshot that is
current in StarRocks' metadata cache, and the run reports a `snapshot` WARN.

## Checks

| Check | SQL pushed down | Result |
|---|---|---|
| `schema` | `ALL_TAB_COLUMNS` / `DESC catalog.db.table` | Missing or extra columns, and per-column type compatibility (overflow, scale loss, `DATE`→`date`, truncation, …) |
| `number_fit` | Declared `NUMBER(p,s)`: none. Plain `NUMBER`/`INTEGER`: one Oracle scan with non-null count, `MIN`, `MAX` and the largest number of decimals used | Target scale ≠ the scale the column needs. More decimals (e.g. `NUMBER(10)` → `decimal(38,10)`) FAIL unless listed in `accepted_types`. Fewer decimals, or values out of range, FAIL as data loss |
| `comments` | `ALL_TAB_COMMENTS` / `ALL_COL_COMMENTS` vs `SHOW FULL COLUMNS` (column comments) and `SHOW CREATE TABLE` (table comment) | **WARN only**: Oracle comments missing in Iceberg, or different (whitespace runs are ignored). SKIP if Oracle has no comments or StarRocks exposes none |
| `row_count` | `COUNT(*)` on both sides | Exact match |
| `partition_counts` | `COUNT(*) GROUP BY TRUNC(col)` / `DATE_TRUNC` (or the raw value) | Per-partition differences |
| `column_profile` | Per column: non-null count; numbers min/max/sum; strings character-length sum/min/max; timestamps min/max plus *day number* and *seconds-of-day* sums; binary byte length | Every differing metric |
| `bucket_fingerprint` | The same aggregates `GROUP BY` bucket (`MOD(pk, N)`, a date truncation, or a custom expression) | List of mismatched buckets |
| `row_diff` | Fetches rows and compares them in Python, by primary key | Missing, extra and changed rows, mismatch counts per column, sample keys and values |
| `target_pk_unique` | `GROUP BY pk HAVING COUNT(*) > 1`, NULL keys | Duplicate or NULL keys in Iceberg |
| `custom` | Your own SQL on each side (`{source}`/`{target}` placeholders) | Each value compared position by position |

`row_compare` modes:

- **`bucketed`** (default): fetch rows only for buckets whose fingerprint differs (up to
  `max_drilldown_buckets`). This scales to very large tables.
- **`full`**: compare every row (refused above `full_max_rows`, default 2M rows).
- **`sample`**: `SAMPLE(sample_percent)` rows from Oracle (max `sample_max_rows`), looked up by key in
  Iceberg. This catches value differences that aggregates could cancel out, but cannot find rows that
  exist only in the target.
- **`none`**.

The recommended setup for big tables is `bucketed` for the main run, plus a scheduled `sample` run.

### Why aggregates instead of hashes

Oracle and StarRocks print numbers, dates and strings differently, so row hashes computed in each
engine never match. The aggregates above give the same number on both engines for the same data. When
rows are compared, both sides are normalised by the same Python code (`normalize.py`):

- `''` in the target is treated as NULL (`empty_string_as_null`), matching Oracle semantics.
- Trailing spaces of `CHAR`/`NCHAR` are ignored (`rtrim_char`).
- `TIMESTAMP WITH TIME ZONE` is read with `SYS_EXTRACT_UTC`, both sessions run in UTC, and a `date`
  equals a timestamp at midnight.
- `NUMBER` values are compared as exact `Decimal`s. Only float/double columns use tolerances
  (`float_rel_tol`, `sum_rel_tol`, per column `float_columns`).
- `NUMBER` values are equal regardless of scale (`1234` = `1234.0000000000`), so the value checks
  never flag extra scale. `number_fit` reports it once per column, as a type finding.
- Columns of unsupported types (`XMLTYPE`, `INTERVAL`, objects, …) produce a schema WARN and are left
  out of value checks. Verify them with `custom` checks.

## Config layout

Either one file with a `tables:` list (as in `config/tables.example.yaml`), or one file per table:

```yaml
# config/migval.yaml: connections, settings, defaults
connections: {...}
defaults: {row_compare: bucketed}
include: ["tables.d/*.yaml"]        # relative to this file, loaded in sorted order
```

```yaml
# config/tables.d/orders.yaml: the same keys as one `tables:` entry
name: orders
source: SALES.ORDERS
target: sales.orders
primary_key: [ORDER_ID]
```

`migval run -c config/migval.yaml` loads both (inline `tables:` first). Errors name the file, and a
table name used twice is an error. `migval-agent` (in `../migval-agent`) writes this layout.

## Configuration reference (per table)

| Key | Default | Meaning |
|---|---|---|
| `name` | required | Unique name used with `-t` |
| `source` | required | `OWNER.TABLE` in Oracle |
| `target` | required | `db.table` (catalog from the connection) or `catalog.db.table` |
| `primary_key` | `[]` | Oracle key column(s). Needed for `row_diff` and `target_pk_unique` |
| `checks` | all | Subset of the checks above |
| `scn` | current SCN | Oracle SCN to read `AS OF` (use the SCN your load used) |
| `use_flashback` | `true` | Set to `false` if flashback is unavailable (then freeze writes instead) |
| `snapshot_id` | none | Iceberg snapshot to validate |
| `exclude_columns` | `[]` | Oracle columns to skip (needs reviewer approval) |
| `ignore_target_columns` | `[]` | Iceberg-only columns added by the loader, e.g. `[_dlt_load_id, _dlt_id]` or `["_dlt_*"]` (case-insensitive `*` patterns). They are not reported as extra columns, are listed under `ignored_in_target` in the schema details, and are never compared. Usually set in `defaults:`. Columns that exist in Oracle are not affected: use `exclude_columns` for those. |
| `column_map` | `{}` | `ORACLE_COL: iceberg_col` for renamed columns (otherwise case-insensitive match) |
| `float_columns` | `{}` | `COL: rel_tolerance` overrides |
| `partition` | none | `{column, granularity: day/month/year/value}` |
| `bucket` | `auto` | `{type: auto/mod/date/custom/none, column, buckets, granularity, oracle_expr, starrocks_expr}`. `auto` picks `MOD(pk, 1024)` for a single integer PK, else the date partition. |
| `row_compare` | `bucketed` | `bucketed`, `full`, `sample` or `none` |
| `sample_percent` / `sample_max_rows` | `0.1` / `10000` | Sample mode |
| `full_max_rows` | `2000000` | Safety limit for full mode |
| `max_drilldown_buckets` / `max_reported_diffs` | `20` / `50` | Size limits for the report |
| `source_filter` / `target_filter` | none | SQL predicates per side (write the same logical filter in each dialect) |
| `empty_string_as_null` / `rtrim_char` | `true` / `true` | Normalisation rules |
| `oracle_hint` | none | e.g. `PARALLEL(8)`, added to Oracle aggregate queries |
| `max_metrics_per_query` | `400` | Splits very wide tables into several queries (Oracle allows max 1000 select items) |
| `accepted_types` | `{}` | `ORACLE_COL: {target_type, reason, approved_by}`: accepts a `number_fit` deviation for exactly that Iceberg type (`DECIMAL(38, 10)` matches `decimal(38,10)`). Per table only, not in `defaults`. If the target type changes, the column FAILs again. Data loss is never accepted. |
| `custom_checks` | `[]` | `{name, oracle_sql, starrocks_sql, tolerance}`. The SQL may use `{source}`/`{target}`; write literal braces as `{{ }}`. |

`defaults:` at the top level applies to every table. Settings (`settings:`): `output_dir`,
`fail_on_warn`, `float_rel_tol`, `float_abs_tol`, `sum_rel_tol`, `refresh_target_metadata` (runs
`REFRESH EXTERNAL TABLE` first).

## Automation

The command is idempotent and read-only, and its exit code is the gate. Typical patterns:

**Airflow**: validate right after the load task, and block publishing or cutover on failure:

```python
from airflow.operators.bash import BashOperator

validate_orders = BashOperator(
    task_id="validate_orders",
    bash_command="migval run -c /opt/migval/config/tables.yaml -t orders -o /data/migval/reports",
    env={"ORACLE_PASSWORD": "{{ conn.oracle_src.password }}",
         "STARROCKS_PASSWORD": "{{ conn.starrocks.password }}"},
    append_env=True,
)
load_orders >> validate_orders >> mark_orders_migrated
```

To pass the exact SCN and snapshot ID from the load task, generate a small per-run config (or
template `scn:`/`snapshot_id:` from XCom) before calling `migval run`.

**Iceberg write-audit-publish**: load into a branch, or stage with `write.wap.enabled=true`,
validate that snapshot by setting `snapshot_id`, then publish (fast-forward/cherry-pick) only if the
exit code is 0.

**Daily reconciliation during CDC/dual-run** (cron):

```cron
30 6 * * *  cd /opt/migval && . .venv/bin/activate && migval run -c config/daily_window.yaml >> logs/daily.log 2>&1
```

Use `source_filter`/`target_filter` for the closed time window (e.g. yesterday) and
`checks: [row_count, partition_counts, bucket_fingerprint, row_diff, target_pk_unique]`.

**Audit trail**: keep the `reports/` directory (or copy `report.json` files into your own
storage or audit table) together with the migration ticket.

## Project layout

```
src/migval/
  cli.py          migval run|ping|list
  config.py       YAML + ${ENV} interpolation, defaults, validation
  connectors.py   Oracle (python-oracledb) and StarRocks (PyMySQL) connectors, UTC sessions
  dialects.py     Engine-neutral SQL expressions per dialect
  schema.py       Type classification, Oracle -> Iceberg compatibility rules, column pairing, metrics
  normalize.py    Python value normalisation and comparison used by row_diff
  checks.py       All checks
  runner.py       Per-table orchestration, report writing (JSON + Markdown)
tests/            Unit tests + end-to-end tests with SQLite-backed fake connectors
```

## Limitations

- `bucketed` needs a bucket expression. String/composite keys need `bucket.type: custom`
  (e.g. on an integer column of the key), a date bucket, or `row_compare: sample`.
- Row diffs hold one bucket (or the full table in `full` mode) in memory. Choose `buckets` so that a
  bucket has at most a few hundred thousand rows.
- Aggregates can, in theory, hide two errors that cancel out exactly. The `sample` mode and
  `custom` KPI checks cover that risk.
- Oracle `LONG`/`LONG RAW` columns cannot be used in most SQL functions. Exclude them and verify
  them with a custom check.
