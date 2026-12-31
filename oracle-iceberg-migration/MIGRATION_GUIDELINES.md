# Oracle → Apache Iceberg Table Migration Guidelines

**Audience:** everyone who migrates, reviews or signs off a table moving from Oracle to Iceberg
(queried through StarRocks).
**Goal:** every migrated table is *provably* identical to its Oracle source, and the evidence is stored.

> TL;DR: Freeze the source (SCN) → map types deliberately → load → run `migval` → triage every
> FAIL/WARN → get sign-off with the stored report. A table is **not migrated** until its validation
> report is green and attached to the migration ticket.

---

## 1. Process overview

| Phase | Output | Owner |
|---|---|---|
| 1. Inventory & analysis | Filled table checklist (§2) | Migration engineer |
| 2. Design & type mapping | Iceberg DDL + mapping doc reviewed (§3, §4) | Engineer + reviewer |
| 3. Load | Iceberg snapshot ID, Oracle SCN used | Engineer |
| 4. Validate | `migval` report (JSON + Markdown) with all checks PASS (§6, §7) | Engineer |
| 5. Triage | Every WARN explained or fixed (§8) | Engineer + reviewer |
| 6. Sign-off | Business owner accepts KPIs (§7.5) | Data owner |
| 7. Cutover | Consumers switched, Oracle frozen/read-only, rollback plan (§9) | Team lead |

Each phase gate is a hard gate: do not skip ahead because "it looked fine".

---

## 2. Pre-migration inventory checklist (per table)

Collect this before writing any DDL:

- [ ] **Size:** row count, segment size (`DBA_SEGMENTS`), growth rate.
- [ ] **Primary key / unique key.** No PK? Find a natural unique key, or agree on one with the owner.
      Row-level validation needs a key, so a table without one needs an explicit decision.
- [ ] **Columns and types** (`ALL_TAB_COLUMNS`), including precision/scale and `CHAR` vs `BYTE`
- [ ] **Table and column comments** (`ALL_TAB_COMMENTS`, `ALL_COL_COMMENTS`): make sure the loader copies them
      length semantics.
- [ ] **Unusual types:** `NUMBER` without precision, `DATE`, `TIMESTAMP WITH (LOCAL) TIME ZONE`,
      `CHAR`/`NCHAR`, `CLOB`/`BLOB`/`LONG`, `RAW`, `XMLTYPE`, `INTERVAL`, `ROWID`, spatial or object types.
- [ ] **Character set:** `NLS_CHARACTERSET` and `NLS_NCHAR_CHARACTERSET` (look for legacy
      single-byte sets such as `WE8ISO8859P1`).
- [ ] **Database/session time zone:** `DBTIMEZONE`, `SESSIONTIMEZONE`. Find out what time zone the
      application *thinks* `DATE` values are in.
- [ ] **Partitioning in Oracle:** scheme, key, and the date range of the data.
- [ ] **Change pattern:** append-only, updates, deletes? This decides one-time copy vs. CDC/dual-run.
- [ ] **Soft deletes, virtual columns, invisible columns, triggers** that compute values.
- [ ] **Downstream consumers:** reports, jobs, APIs, and the queries they run (needed for partition
      design and the KPI checks).
- [ ] **Business KPIs** the owner trusts, e.g. "sum of `AMOUNT` per month". These become custom checks.

---

## 3. Iceberg table design rules

- **Names:** lowercase `snake_case` for tables and columns. Iceberg and StarRocks are case-sensitive in
  ways Oracle (uppercase by default) is not. Record any renames in the config `column_map`.
- **Format version 2** (row-level deletes, required for CDC/merge workloads).
- **Partitioning:** use Iceberg *hidden* partition transforms (`day(ts)`, `month(ts)`,
  `bucket(16, id)`) based on how consumers filter. Do **not** copy the Oracle partition scheme blindly.
  Aim for files of roughly 128 MB to 512 MB, and avoid partitions with only a few MB of data.
- **Sort order:** set a sort order on the most common filter/join column to improve pruning.
- **File format:** Parquet with zstd or snappy.
- **Nullability:** keep `NOT NULL` for PK columns. Other columns may be optional.
- **Never** change the table's schema between the load and validation. Pin the snapshot ID you
  validated.

---

## 4. Data type mapping: what to watch for

Most real migration defects come from type conversion. Use this mapping unless the reviewer approves
something else.

| Oracle type | Iceberg type | Watch out for |
|---|---|---|
| `NUMBER(p,0)`, p ≤ 9 | `int` (or `long`) | Overflow if p is wrong in practice. Check MAX/MIN. |
| `NUMBER(p,0)`, 10 ≤ p ≤ 18 | `long` | |
| `NUMBER(p,0)`, p > 18 | `decimal(p,0)` | `long` overflows above 9.22e18. |
| `NUMBER(p,s)` | `decimal(p,s)` | Never use `double` for money or quantities. |
| `NUMBER` (no precision) | `decimal(38,s)` with s chosen from **profiling the data** | The most dangerous type: Oracle stores up to 38 significant digits with any scale. Profile max scale and max integer digits before choosing. Load tools pick a scale without looking at the data (Spark JDBC: `decimal(38,10)`, dlt: `decimal(38,9)`); `migval number_fit` flags it. |
| `FLOAT`, `BINARY_FLOAT`, `BINARY_DOUBLE` | `float` / `double` | Compare with a tolerance only. |
| `DATE` | `timestamp` | **An Oracle `DATE` contains a time of day.** Mapping to `date` silently drops it. Use `date` only if you have proved all values are at midnight. |
| `TIMESTAMP(n)` | `timestamp` | Iceberg stores microseconds. `TIMESTAMP(7..9)` loses nanoseconds. |
| `TIMESTAMP WITH TIME ZONE` | `timestamptz` | Stored as UTC; the original offset/region is lost. If the offset matters, store it in an extra column. |
| `TIMESTAMP WITH LOCAL TIME ZONE` | `timestamptz` | Its value depends on the session time zone in Oracle. Extract it in UTC. |
| `VARCHAR2`, `NVARCHAR2` | `string` | Character set conversion, and `''` vs NULL (see below). |
| `CHAR(n)`, `NCHAR(n)` | `string` | Oracle pads with trailing spaces. Agree whether to trim. Default rule: **trim**. |
| `CLOB`, `NCLOB`, `LONG` | `string` | Large values: check extractor limits and memory. |
| `RAW`, `BLOB`, `LONG RAW` | `binary` | Do not hex-encode into strings unless agreed. |
| `NUMBER(1)` used as a flag | `boolean` (optional) | Document the mapping 0/1 → false/true, and check for other values. |
| `INTERVAL ...` | `long` (seconds/months) or `string` | No native type. Document the encoding. |
| `XMLTYPE`, `SDO_GEOMETRY`, object types | `string` (serialised) | Needs an explicit design decision. Excluded from automatic value checks. |
| `ROWID`, `UROWID` | usually dropped | Physical address, meaningless outside Oracle. |

### Oracle semantics that bite

1. **Empty string = NULL.** Oracle cannot store `''`; it becomes NULL. Your pipeline might write `''`
   to Iceberg. Rule: **the Iceberg table must not contain `''` for migrated columns, except where the
   owner explicitly wants them.** The validator treats `''` in the target as NULL by default
   (`empty_string_as_null`).
2. **CHAR padding:** `'AB'` in `CHAR(5)` is `'AB   '`. Joins and filters on the trimmed value will
   behave differently if you keep the padding.
3. **Time zones:** run extraction with an explicit session time zone (`ALTER SESSION SET TIME_ZONE='UTC'`)
   and convert `TIMESTAMP WITH TIME ZONE` with `SYS_EXTRACT_UTC`. In StarRocks, `timestamptz` columns are
   shown in the *session* time zone, so always compare with `SET time_zone='+00:00'`.
4. **Character sets:** a legacy Oracle charset or a wrong `NLS_LANG` on the extractor produces
   mojibake (`Ã©` instead of `é`). The validator compares character lengths. Also spot-check rows that
   contain non-ASCII characters.
5. **Number formatting:** never move numbers through text with locale-dependent formats (`1.234,5`).
6. **Floating point:** `BINARY_DOUBLE` values summed in a different order give slightly different
   totals. Tolerances are expected *only* for float columns.

---

## 5. Consistent snapshots: freeze both sides

If the source changes during validation, you get false mismatches that waste days.

- **Oracle:** read with a Flashback query, `SELECT ... FROM t AS OF SCN <scn>`. Capture the SCN when
  extraction starts (`SELECT CURRENT_SCN FROM V$DATABASE`), and use **the same SCN** for loading and
  for validation.
  - This requires the `FLASHBACK` privilege on the table, and enough `UNDO_RETENTION` to cover the
    load plus validation window. Ask the DBA, and if retention is short, validate soon after loading.
  - If flashback is impossible, validate during a write freeze, or use filters that exclude the
    "moving" window (e.g. only rows older than today).
- **Iceberg:** record the snapshot ID your load produced and validate *that* snapshot
  (`FOR VERSION AS OF <snapshot_id>` in StarRocks). Note that StarRocks caches Iceberg metadata, so a
  freshly committed snapshot may not be visible right away unless you pin the snapshot ID or the
  catalog cache has been refreshed.
- Store the SCN and snapshot ID in the validation report. That is the evidence.

---

## 6. Validation levels

Run the levels from cheapest to most expensive, and drill down only where something fails.

| Level | Check (`migval` name) | What it proves | Typical defect caught |
|---|---|---|---|
| L0 | `schema` | Every column exists with a compatible type, precision and scale | Dropped column, `DATE`→`date`, `NUMBER`→`double`, too-small decimal, too-short varchar |
| L0 | `number_fit` | Each `NUMBER` keeps exactly the scale it needs: the declared scale, or for plain `NUMBER` the largest scale in the data; and the data fits the target range | Spark/dlt default `decimal(38,10)`/`decimal(38,9)` on whole numbers, rounding to too few decimals |
| L0 | `comments` | Oracle table and column comments exist in Iceberg with the same text (WARN only) | Loader dropped the comments (Spark JDBC and dlt do not copy them) |
| L1 | `row_count` | Same number of rows | Missing or duplicate load batch, wrong filter |
| L1 | `partition_counts` | Same rows per day/month | Partial partition loads, time zone shift at day boundaries |
| L2 | `column_profile` | Per column: non-null count, min/max/sum (numbers), character-length stats (strings), min/max plus day/second checksums (timestamps) | Truncation, rounding, NULL/`''` problems, time loss, charset damage |
| L3 | `bucket_fingerprint` | The same aggregates per PK bucket (e.g. `MOD(id, 1024)`), so mismatches can be located | Errors confined to a small set of rows |
| L3 | `row_diff` | Row-by-row, column-by-column comparison by PK (only in mismatched buckets, a sample, or the full table) | Exact list of the missing, extra and changed rows |
| L4 | `target_pk_unique` | No duplicate or NULL keys in Iceberg | Re-run or append bugs, CDC merge bugs |
| L4 | `custom` | Business KPIs the owner trusts | Semantic errors invisible to the other levels |

Why fingerprints and not hashes? Oracle and StarRocks format values differently, so row hashes
computed in each engine never match. `migval` compares engine-neutral aggregates in SQL, then fetches
the actual rows into Python and normalises both sides with the same code.

---

## 7. Acceptance criteria (definition of done)

A table is accepted when **all** of the following hold:

1. **Schema:** no FAIL in `schema` or `number_fit`. Each WARN is either fixed or documented and approved
   in the ticket. A numeric scale deviation is approved by an `accepted_types` entry (exact target type,
   reason, approver), which the report shows as evidence.
2. **Counts:** total and per-partition row counts match **exactly**.
3. **Profiles and fingerprints:** match exactly. Float columns may differ only within the configured
   tolerance (default relative 1e-9 per value, 1e-6 for sums).
4. **Row diff:** zero missing, zero extra and zero changed rows in every checked bucket or sample.
   - Tables ≤ ~2M rows: `row_compare: full`.
   - Larger tables: `bucketed` (drill down into mismatched buckets) **plus** a `sample` run.
5. **Business sign-off:** the data owner has confirmed the custom KPI checks (§7.5) and reviewed the
   report.
6. **Evidence:** the `migval` JSON and Markdown report, with the SCN and snapshot ID, is attached to the
   migration ticket.

### 7.5 Custom KPI checks

Ask the data owner for 2–5 numbers they look at regularly, and encode them in the config, for example:

```yaml
custom_checks:
  - name: revenue_2025
    oracle_sql: "SELECT SUM(amount) FROM {source} WHERE order_date >= DATE '2025-01-01' AND order_date < DATE '2026-01-01'"
    starrocks_sql: "SELECT SUM(amount) FROM {target} WHERE order_date >= '2025-01-01' AND order_date < '2026-01-01'"
```

---

## 8. Triage guide: symptom → likely cause

| Symptom | Likely cause | Fix |
|---|---|---|
| Row count differs by exactly one batch size | A failed or retried batch, or a duplicate append | Re-load idempotently (overwrite partition / MERGE) |
| Partition counts shift between adjacent days, total equal | Time zone conversion on the partition column | Extract in UTC; check the session time zones on both sides |
| `seconds_of_day` sum is 0 in target | `DATE` mapped to `date`, time dropped | Map to `timestamp` |
| `sum` differs slightly on a `NUMBER` column | Mapped to `double`, or decimal scale too small | Use `decimal(p,s)` with the right scale |
| `non_null` count higher in target for strings | Target contains `''` (Oracle would have NULL) | Convert `''` to NULL in the pipeline, or set and document `empty_string_as_null` |
| `len_sum` higher in target | `CHAR` padding kept on one side | Agree on trimming; set `rtrim_char` |
| `len_sum` differs on text with accents | Charset/NLS_LANG problem during extraction | Fix the extractor encoding (UTF-8 end to end) |
| Mismatches only in rows that changed recently | Source changed during the load (no SCN pinning) | Load and validate `AS OF SCN` |
| Duplicate PKs in target | Load job re-run without overwrite | Make loads idempotent |
| Only float columns differ, within ~1e-12 | Normal floating-point behaviour | Adjust the tolerance (with reviewer approval) |

**Never** "fix" a validation failure by widening tolerances, excluding columns or adding filters
without reviewer approval written in the ticket.

---

## 9. Cutover & rollback

1. Validate on the final load, at the final SCN.
2. For a CDC or dual-run period: run `partition_counts` + `bucket_fingerprint` daily for the recent
   window (`source_filter`/`target_filter`) until cutover.
3. Switch consumers. Make the Oracle table read-only (`ALTER TABLE ... READ ONLY`) and keep it until
   the agreed retention date.
4. Rollback plan: consumers can point back to Oracle. Iceberg snapshots allow rolling back the table
   (`rollback_to_snapshot`).
5. After cutover, keep Iceberg maintenance running: expire snapshots, rewrite small data files,
   remove orphan files. Do not expire the validated snapshot before sign-off is complete.

---

## 10. Anti-patterns (don't)

- Comparing only `COUNT(*)`.
- Validating against a live, changing Oracle table without SCN pinning.
- Moving data through CSV with default settings (loses NULL vs `''`, precision and encoding).
- Using `double` for `NUMBER` "because it's easier".
- Excluding a failing column from validation to get a green report.
- Comparing hashes or `TO_CHAR` output across engines (formats never match).
- Running full-table row diffs on billion-row tables from a laptop. Use buckets and samples.
- Signing off without the data owner.

---

## 11. How to run the validator

See `migval/README.md`. Short version:

```bash
export ORACLE_PASSWORD=... STARROCKS_PASSWORD=...
migval ping -c config/tables.yaml                 # test connections
migval run  -c config/tables.yaml -t orders       # validate one table
migval run  -c config/tables.yaml                 # validate all tables
```

The exit code is non-zero if any check FAILs or ERRORs, so the command can be used directly as a gate
in Airflow, a CI job or cron. Reports are written to `reports/<timestamp>/report.{json,md}`.
