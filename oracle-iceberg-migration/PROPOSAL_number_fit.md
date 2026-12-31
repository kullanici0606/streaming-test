# Proposal: `number_fit` check in migval

Status: **draft, for review** · Author: Yakup (drafted with Claude) · Date: 2026-12-30

## 1. Problem

Oracle `NUMBER` columns were migrated to Iceberg as `decimal(38,10)`. Oracle shows `12312`, while
Iceberg shows `12312.0000000000`.

Load tools do this by default when they cannot see a declared scale. Spark's JDBC reader maps a plain
`NUMBER` to `decimal(38,10)`. dlt uses its default decimal type, `decimal(38,9)`. Both
pick a scale without looking at the data. The scale is usually more than the data needs.

The values are numerically equal, so migval passes every check today:

- `column_profile` and `bucket_fingerprint` compare `SUM`/`MIN`/`MAX` as exact Python `Decimal` values.
- `row_diff` compares values the same way.
- `schema` gives only a generic WARN for plain `NUMBER`. It PASSes `NUMBER(12,2)` → `decimal(38,9)`
  and `NUMBER(10)` → `decimal(38,10)` without any message.

The extra scale still causes real problems for consumers:

| Problem | Example |
|---|---|
| Casting to string | `CAST(col AS STRING)` gives `'12312.0000000000'`, which is not `'12312'`. This breaks hashes, concatenated keys, CSV comparisons and string-keyed lookups. |
| Java clients | `BigDecimal.equals()` takes the scale into account: `12312` vs `12312.0000000000` returns `false`. |
| Range | Every extra decimal is one integer digit less: `decimal(38,10)` keeps only 28. |

`MIGRATION_GUIDELINES.md` §4 already requires:

- `NUMBER(p,s)` → `decimal(p,s)`, i.e. the declared scale.
- Plain `NUMBER` → `decimal(38,s)` "with s chosen from **profiling the data**".

migval does not enforce this, and it never profiles the data.

## 2. Decisions

| Question | Decision |
|---|---|
| What is checked | **Scale only**: the target must not use more decimals than the column needs, and must be able to hold the data. |
| Severity of an unaccepted deviation | **FAIL**: blocks the pipeline (exit code 1) |
| Scope | **Numeric only**: Oracle `NUMBER` with an integer or `decimal` target. Float targets keep their `schema` rules. `DATE`→`timestamp` etc. are unchanged. |
| `bigint` vs `decimal(p,0)` | **Both are fine.** No preference is enforced (possible follow-up, §8). |
| How a deviation is accepted | **Per column, per table, tied to the exact target type, with a reason** (and an optional approver) |
| Backward compatibility | Not a concern: migval has no existing users yet. |

Key principle: this is a **type finding**, not a value difference. It is reported once per column. It
must not appear in `row_diff`, which would flag every row of the table as "changed".

## 3. Rule

One rule for every Oracle `NUMBER` column with an integer or `decimal` target.

**Needed scale**

- Declared `NUMBER(p,s)`: `max(s, 0)`, the declared scale. No query is needed.
- Plain `NUMBER` (no precision, which also covers `INTEGER` and `NUMBER(*,0)`): the largest number
  of decimals found in the data (§3.1).

**Target scale**: `s` for `decimal(p,s)`, 0 for `int`/`bigint` and the other integer types.

| Situation | Result |
|---|---|
| Target scale > needed scale | **Deviation**: "uses s decimals, needs n" → FAIL unless accepted (§4) |
| Target scale < needed scale | **FAIL: data loss** (cannot be accepted) |
| Plain `NUMBER` only: data MIN/MAX outside the target's range | **FAIL: data loss** (cannot be accepted) |
| Plain `NUMBER` only: no non-null values | WARN "no data to profile" |
| Otherwise | PASS |

Notes:

- For a declared type, the range is already checked by `schema`. A scale loss is reported by both
  checks, which is harmless.
- For a declared type the declared scale is what counts, not the data. `NUMBER(12,2)` → `decimal(12,2)`
  PASSes even if every value happens to be whole.
- The target's range is `|v| < 10^(p−s)` for `decimal(p,s)`, and the usual limits for integer types
  (`bigint`: −2^63 … 2^63−1).

Examples:

| Oracle | Target | Result |
|---|---|---|
| `NUMBER(10)` | `bigint` or `decimal(10,0)` | PASS |
| `NUMBER(10)` | `decimal(38,10)` | Deviation (10 vs 0) |
| `NUMBER(12,2)` | `decimal(12,2)` or `decimal(38,2)` | PASS |
| `NUMBER(12,2)` | `decimal(38,9)` | Deviation (9 vs 2) |
| `NUMBER`, whole numbers | `decimal(38,10)` / `decimal(38,9)` | Deviation (10 or 9 vs 0) |
| `NUMBER`, whole numbers | `bigint` or `decimal(38,0)` | PASS |
| `NUMBER`, at most 2 decimals | `decimal(38,2)` | PASS |
| `NUMBER`, 3 decimals in the data | `decimal(38,2)` or `bigint` | Data loss |

### 3.1 Profiling plain `NUMBER`

One aggregate scan on Oracle, chunked like `column_profile`, only when the table has plain `NUMBER`
columns. Per column, with `t` the target scale:

```sql
SUM(CASE WHEN col IS NOT NULL THEN 1 ELSE 0 END)   -- non_null
MIN(col)
MAX(col)
MAX(CASE WHEN col IS NULL THEN NULL
         WHEN col = TRUNC(col, 0) THEN 0
         WHEN col = TRUNC(col, 1) THEN 1
         ...
         WHEN col = TRUNC(col, t) THEN t
         ELSE t + 1 END)                            -- needed scale; t + 1 means "more than t"
```

The last expression returns the needed scale directly. The `IS NULL` branch is required: without it,
a NULL fails every `=` test, falls through to `ELSE t + 1`, and would be reported as data loss.

Cost: one full scan of the Oracle table, with 4 aggregates per plain `NUMBER` column, so about 100
columns fit in one query at the default `max_metrics_per_query: 400`. The scan uses `oracle_hint`,
`AS OF SCN` and `source_filter` like the other checks. When `source_filter` is set, the details say
"profiled with source_filter", because a filtered window can need fewer decimals than the full table.
Iceberg is not queried.

## 4. Accepting a deviation

New per-table setting (not merged from `defaults:`). Keys are Oracle column names:

```yaml
tables:
  - name: orders
    accepted_types:
      ORDER_ID:
        target_type: "decimal(38,10)"          # must match the actual Iceberg type
        reason: "MIG-123: consumers cast to bigint; rebuild planned in Q2"
        approved_by: "data owner (J. Smith)"    # optional
```

Behaviour:

| Situation | Result |
|---|---|
| Deviation, with an acceptance for the same `target_type` | Counts as PASS. The reason and approver appear in the report (evidence for the ticket, §7 of the guidelines). |
| Deviation, with an acceptance for a **different** type | FAIL: "acceptance is for X but target is Y". If the table is rebuilt, the old acceptance does not carry over silently. |
| Data loss | FAIL, whatever is in `accepted_types` |
| Acceptance for a column with no deviation | Listed as "unused" in the details. Status is unchanged. |

`target_type` is parsed with the same code as the StarRocks `DESC` output (`starrocks_column()`), and
the base type, precision and scale are compared. This means `DECIMAL(38, 10)` matches `decimal(38,10)`.
A missing `reason` or an unknown key is a config error.

## 5. Report output

Example check result:

```
number_fit | FAIL | 12 numeric columns, 3 deviations (1 accepted), 0 data loss
```

The details list each column that is not a plain PASS, under the key `findings`: Oracle type, Iceberg
type, needed scale, target scale, MIN/MAX (plain `NUMBER` only), the finding, and the acceptance
(reason and approver) if there is one. `report.md` shows these details whenever a deviation was
accepted, even when the check PASSes.

## 6. Changes per file

| File | Change |
|---|---|
| `migval/src/migval/config.py` | Add `number_fit` to `ALL_CHECKS`, after `schema`. Add the `AcceptedType` dataclass and `TableConfig.accepted_types` (keys upper-cased). Parse the nested entries with `_build`, which rejects unknown keys. |
| `migval/src/migval/schema.py` | Add a pure rule function `number_fit(src, tgt, profile)` so it can be unit tested. In `compatibility()`, remove the plain-`NUMBER` WARN for integer and decimal targets (`number_fit` covers them). Keep it for float targets. |
| `migval/src/migval/checks.py` | Add `check_number_fit()` and register it in `CHECKS`. |
| `migval/src/migval/runner.py` | In `render_markdown`, also render details when a check has accepted deviations. |
| `migval/tests/test_units.py` | Parametrized rule tests and config parsing tests. |
| `migval/tests/test_end_to_end.py` | Make the `FakeDB` table definition configurable (it is hard-coded today) and add the cases below. |
| `migval/README.md`, `migval/config/tables.example.yaml` | Document the check and `accepted_types`. |
| `MIGRATION_GUIDELINES.md` | §4: note that Spark and dlt add scale by default and that `number_fit` catches it. §6: add `number_fit` to the check layers. §7 item 1: `accepted_types` is the documented approval for numeric deviations. |

## 7. Tests

- **Rule unit tests** (one per row of the examples table in §3, plus):
  - plain `NUMBER` → `bigint` with a fractional value → data loss
  - plain `NUMBER` → `decimal(38,10)` with a value of 29 integer digits → data loss
  - plain `NUMBER` with no data → WARN
  - plain `NUMBER` with 10 decimals → `decimal(38,10)` → PASS
  - `NUMBER(5,-2)` → `decimal(7,0)` → PASS
- **Acceptance tests:** matching type (including `DECIMAL(38, 10)` spelling) → PASS; other type → FAIL;
  data loss stays FAIL; unused acceptance is listed; missing `reason` is a config error.
- **End-to-end** (SQLite fakes, no database):
  - plain `NUMBER` with whole numbers → `DECIMAL(38,10)` gives FAIL and exit 1 (the Spark default)
  - plain `NUMBER` with whole numbers → `DECIMAL(38,9)` gives FAIL (the dlt default)
  - the same with a matching acceptance gives PASS, exit 0, and the reason in `report.md`
  - existing tests stay green (`NUMBER(10)`→`BIGINT`, `NUMBER(12,2)`→`DECIMAL(12,2)`)
  - test values must be exactly representable as binary floats (e.g. 0.5, 0.25), because SQLite
    stores them as REAL
- **Command:** `cd migval && PYTHONPATH=src python3 -m pytest -q`

## 8. Questions for the reviewer

1. **Is the extra full scan of Oracle acceptable for very large tables?** It only runs when the
   table has plain `NUMBER` columns, with 4 cheap aggregates per column.
2. **Follow-up:** prefer `bigint` over `decimal(p,0)` when the values fit, and a cross-table check that
   same-named columns (likely join keys) have the same Iceberg type in every configured table.
