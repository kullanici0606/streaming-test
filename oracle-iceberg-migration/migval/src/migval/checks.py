"""Validation checks. Each check takes a Context and returns a list of CheckResult."""
from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

from .config import ALL_CHECKS, Settings, TableConfig
from .dialects import ORACLE, STARROCKS
from .normalize import as_number, jsonable, normalize, normalize_key, normalize_key_part, values_equal
from .schema import (DATA_LOSS, DEVIATION, FAIL, NUMBER_FIT_OK, PASS, STRING_KINDS, TIME_KINDS,
                     WARN, ColumnPair, SchemaMatch, compatibility, fetch_oracle_comments,
                     fetch_starrocks_comments, needs_profile, number_fit,
                     number_fit_applies, starrocks_column, target_scale, type_key)

log = logging.getLogger(__name__)

SKIP, ERROR = "SKIP", "ERROR"
STATUS_ORDER = {SKIP: 0, PASS: 1, WARN: 2, FAIL: 3, ERROR: 4}


def worst(statuses: Iterable[str]) -> str:
    return max(statuses, key=lambda s: STATUS_ORDER[s], default=SKIP)


@dataclass
class CheckResult:
    check: str
    status: str
    message: str
    details: Dict[str, Any] = field(default_factory=dict)
    seconds: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        return {"check": self.check, "status": self.status, "message": self.message,
                "seconds": round(self.seconds, 2), "details": jsonable(self.details)}


@dataclass
class Context:
    table: TableConfig
    settings: Settings
    src: Any                      # Connector (Oracle)
    tgt: Any                      # Connector (StarRocks)
    src_ref: str
    tgt_ref: str
    schema: SchemaMatch
    scn: Optional[int] = None
    cache: Dict[str, Any] = field(default_factory=dict)
    checks: List[str] = field(default_factory=lambda: list(ALL_CHECKS))   # checks run in this validation
    _pool: ThreadPoolExecutor = field(default_factory=lambda: ThreadPoolExecutor(max_workers=2))

    # --- helpers ------------------------------------------------------------------------------
    @property
    def pairs(self) -> List[ColumnPair]:
        return [p for p in self.schema.pairs if p.checkable]

    def pair(self, src_name: str) -> ColumnPair:
        for p in self.schema.pairs:
            if p.src.name.upper() == src_name.upper():
                return p
        raise KeyError(f"column {src_name} not found in both source and target")

    @property
    def pk_pairs(self) -> List[ColumnPair]:
        if not self.table.primary_key:
            raise ValueError("primary_key is not configured")
        return [self.pair(c) for c in self.table.primary_key]

    def src_where(self, extra: Optional[str] = None) -> str:
        return _where(self.table.source_filter, extra)

    def tgt_where(self, extra: Optional[str] = None) -> str:
        return _where(self.table.target_filter, extra)

    def hint(self) -> str:
        return ORACLE.hint(self.table.oracle_hint)

    def both(self, src_sql: str, tgt_sql: str, src_params=None, tgt_params=None):
        fs = self._pool.submit(self.src.query, src_sql, src_params)
        ft = self._pool.submit(self.tgt.query, tgt_sql, tgt_params)
        return fs.result()[1], ft.result()[1]

    def rel_tol(self, pair: ColumnPair, default: float) -> float:
        return self.table.float_columns.get(pair.src.name.upper(), default)

    def close(self) -> None:
        self._pool.shutdown(wait=False)


def _where(*conds: Optional[str]) -> str:
    conds = [c for c in conds if c]
    return (" WHERE " + " AND ".join(f"({c})" for c in conds)) if conds else ""


def _chunks(seq: Sequence, n: int) -> List[Sequence]:
    return [seq[i:i + n] for i in range(0, len(seq), max(1, n))] or [[]]


def metric_equal(ctx: Context, pair: ColumnPair, metric: str, a: Any, b: Any) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if pair.src.kind in TIME_KINDS and metric in ("min", "max"):
        return normalize(a) == normalize(b)
    if pair.is_float and metric in ("sum", "min", "max"):
        default = ctx.settings.sum_rel_tol if metric == "sum" else ctx.settings.float_rel_tol
        return values_equal(a, b, True, ctx.rel_tol(pair, default), ctx.settings.float_abs_tol)
    try:
        return as_number(a) == as_number(b)
    except Exception:
        return normalize(a) == normalize(b)


# =============================================================================================
# L0 schema
# =============================================================================================
def check_schema(ctx: Context) -> List[CheckResult]:
    sm = ctx.schema
    columns = []
    for p in sm.pairs:
        status, msg = compatibility(p.src, p.tgt)
        if status == PASS and needs_profile(p.src) and number_fit_applies(p.src, p.tgt) \
                and "number_fit" not in ctx.checks:
            status, msg = WARN, (f"Oracle NUMBER without precision mapped to {p.tgt.type}; "
                                 "scale and range are not checked because number_fit is not run")
        columns.append({"column": p.src.name, "target_column": p.tgt.name, "source_type": p.src.type,
                        "target_type": p.tgt.type, "status": status, "message": msg})
    statuses = [c["status"] for c in columns]
    if sm.missing_in_target:
        statuses.append(FAIL)
    if sm.extra_in_target:
        statuses.append(WARN)
    status = worst(statuses) if statuses else FAIL
    n_fail = sum(1 for c in columns if c["status"] == FAIL)
    n_warn = sum(1 for c in columns if c["status"] == WARN)
    msg = (f"{len(sm.pairs)} columns matched, {n_fail} incompatible, {n_warn} warnings, "
           f"{len(sm.missing_in_target)} missing in target, {len(sm.extra_in_target)} extra in target")
    if sm.ignored_in_target:
        msg += f", {len(sm.ignored_in_target)} ignored in target ({', '.join(sm.ignored_in_target[:5])})"
    return [CheckResult("schema", status, msg, {
        "missing_in_target": sm.missing_in_target,
        "extra_in_target": sm.extra_in_target,
        "excluded": sm.excluded,
        "ignored_in_target": sm.ignored_in_target,
        "issues": [c for c in columns if c["status"] != PASS],
        "columns": columns,
    })]


# =============================================================================================
# L0 number_fit: target scale must equal the scale the NUMBER needs
# =============================================================================================
def _number_profiles(ctx: Context, pairs: List[ColumnPair]) -> Dict[str, Dict[str, Any]]:
    """One Oracle scan (chunked) with non-null count, MIN, MAX and, without declared scale, the needed scale."""
    items = []
    for p in pairs:
        e = p.src_expr()
        items += [(p, "non_null", ORACLE.count_not_null(e)), (p, "min", f"MIN({e})"), (p, "max", f"MAX({e})")]
        if p.src.scale is None:
            items.append((p, "scale", ORACLE.needed_scale(e, target_scale(p.tgt))))
    out: Dict[str, Dict[str, Any]] = {p.src.name: {"scale": None} for p in pairs}
    for chunk in _chunks(items, ctx.table.max_metrics_per_query):
        if not chunk:
            continue
        _, rows = ctx.src.query(
            f"SELECT {ctx.hint()}{', '.join(m[2] for m in chunk)} FROM {ctx.src_ref}{ctx.src_where()}")
        for (p, name, _), v in zip(chunk, rows[0]):
            out[p.src.name][name] = v
    return out


def check_number_fit(ctx: Context) -> List[CheckResult]:
    pairs = [p for p in ctx.schema.pairs if number_fit_applies(p.src, p.tgt)]
    accepted = ctx.table.accepted_types
    unused = sorted(set(accepted) - {p.src.name.upper() for p in pairs})
    if not pairs:
        return [CheckResult("number_fit", SKIP, "no Oracle NUMBER columns with an integer or decimal target",
                            {"unused_acceptances": unused} if unused else {})]
    to_profile = [p for p in pairs if needs_profile(p.src) and target_scale(p.tgt) is not None]
    profiles = _number_profiles(ctx, to_profile) if to_profile else {}

    findings, statuses = [], []
    n_dev = n_acc = n_loss = 0
    for p in pairs:
        finding, msg, info = number_fit(p.src, p.tgt, profiles.get(p.src.name))
        acc = accepted.get(p.src.name.upper())
        status = PASS
        entry = {"column": p.src.name, "target_column": p.tgt.name, "source_type": _oracle_type(p),
                 "target_type": p.tgt.type, "finding": finding, "message": msg, **info}
        if finding == DEVIATION:
            n_dev += 1
            if acc is None:
                status = FAIL
            elif type_key(starrocks_column(p.tgt.name, acc.target_type, "YES")) == type_key(p.tgt):
                n_acc += 1
                entry["accepted"] = {"reason": acc.reason, "approved_by": acc.approved_by}
            else:
                status = FAIL
                entry["message"] += f"; acceptance is for {acc.target_type} but target is {p.tgt.type}"
        elif finding == DATA_LOSS:
            n_loss += 1
            status = FAIL
        elif finding != NUMBER_FIT_OK:
            status = WARN               # no data to profile, or unreadable target type
        if acc is not None and finding != DEVIATION:
            unused.append(p.src.name)
        if finding != NUMBER_FIT_OK:
            entry["status"] = status
            findings.append(entry)
        statuses.append(status)

    msg = f"{len(pairs)} numeric columns, {n_dev} deviations ({n_acc} accepted), {n_loss} data loss"
    n_warn = sum(1 for s in statuses if s == WARN)
    if n_warn:
        msg += f", {n_warn} not checked (no data or unknown target type)"
    details: Dict[str, Any] = {"findings": findings, "accepted": n_acc}
    if unused:
        details["unused_acceptances"] = sorted(unused)
    if to_profile and ctx.table.source_filter:
        details["note"] = "profiled with source_filter: the full table may need more decimals"
    return [CheckResult("number_fit", worst(statuses), msg, details)]


def _oracle_type(p: ColumnPair) -> str:
    c = p.src
    if c.precision is None:
        return c.type if c.scale is None else f"{c.type}(*,{c.scale})"
    return f"{c.type}({c.precision},{c.scale or 0})"


# =============================================================================================
# L0 comments: Oracle table/column comments are carried over to Iceberg (WARN only)
# =============================================================================================
def _clip(text: str, n: int = 200) -> str:
    return text if len(text) <= n else text[:n] + "..."


def check_comments(ctx: Context) -> List[CheckResult]:
    src = fetch_oracle_comments(ctx.src, ctx.table.source)
    tgt = fetch_starrocks_comments(ctx.tgt, ctx.tgt_ref)
    if not src.table and not any(src.columns.values()):
        return [CheckResult("comments", SKIP, "no comments in Oracle")]
    if tgt.table is None and tgt.columns is None:
        return [CheckResult("comments", SKIP, "target does not expose comments")]

    parts, details, warn = [], {}, False
    if src.table and tgt.table is not None:
        if not tgt.table:
            parts.append("table comment missing")
            details["table"] = {"status": "missing_in_target", "source": _clip(src.table)}
            warn = True
        elif tgt.table != src.table:
            parts.append("table comment different")
            details["table"] = {"status": "different", "source": _clip(src.table), "target": _clip(tgt.table)}
            warn = True
    elif src.table:
        parts.append("table comment not checked (target does not expose it)")

    if tgt.columns is None:
        parts.append("column comments not checked (target does not expose them)")
    else:
        by_lower = {k.lower(): v for k, v in tgt.columns.items()}
        missing, different, extra = [], [], []
        n_src = 0
        for p in ctx.schema.pairs:
            s, t = src.columns.get(p.src.name, ""), by_lower.get(p.tgt.name.lower(), "")
            n_src += bool(s)
            if s and not t:
                missing.append(p.src.name)
            elif s and t != s:
                different.append({"column": p.src.name, "source": _clip(s), "target": _clip(t)})
            elif t and not s:
                extra.append(p.src.name)
        if n_src or extra:
            parts.append(f"{len(missing)} of {n_src} column comments missing, {len(different)} different")
        warn = warn or bool(missing or different)
        details.update(missing_in_target=missing, different=different[:ctx.table.max_reported_diffs],
                       extra_in_target=extra)
    return [CheckResult("comments", WARN if warn else PASS, "; ".join(parts) or "comments match", details)]


# =============================================================================================
# L1 counts
# =============================================================================================
def row_counts(ctx: Context) -> Tuple[int, int]:
    if "row_counts" not in ctx.cache:
        s, t = ctx.both(
            f"SELECT {ctx.hint()}COUNT(*) FROM {ctx.src_ref}{ctx.src_where()}",
            f"SELECT COUNT(*) FROM {ctx.tgt_ref}{ctx.tgt_where()}",
        )
        ctx.cache["row_counts"] = (int(s[0][0]), int(t[0][0]))
    return ctx.cache["row_counts"]


def check_row_count(ctx: Context) -> List[CheckResult]:
    s, t = row_counts(ctx)
    status = PASS if s == t else FAIL
    return [CheckResult("row_count", status, f"source={s:,} target={t:,} diff={t - s:+,}",
                        {"source": s, "target": t})]


def check_partition_counts(ctx: Context) -> List[CheckResult]:
    spec = ctx.table.partition
    if not spec:
        return [CheckResult("partition_counts", SKIP, "no partition column configured")]
    pair = ctx.pair(spec.column)
    se, te = pair.src_expr(), pair.tgt_expr()
    if spec.granularity != "value":
        se, te = ORACLE.trunc_date(se, spec.granularity), STARROCKS.trunc_date(te, spec.granularity)
    s_rows, t_rows = ctx.both(
        f"SELECT {ctx.hint()}{se}, COUNT(*) FROM {ctx.src_ref}{ctx.src_where()} GROUP BY {se}",
        f"SELECT {te}, COUNT(*) FROM {ctx.tgt_ref}{ctx.tgt_where()} GROUP BY {te}",
    )
    s = {normalize_key_part(k): int(c) for k, c in s_rows}
    t = {normalize_key_part(k): int(c) for k, c in t_rows}
    diffs = []
    for k in _sorted(set(s) | set(t)):
        if s.get(k, 0) != t.get(k, 0):
            diffs.append({"partition": k, "source": s.get(k, 0), "target": t.get(k, 0)})
    status = PASS if not diffs else FAIL
    return [CheckResult(
        "partition_counts", status,
        f"{len(s | t)} partitions by {spec.granularity}({spec.column}), {len(diffs)} differ",
        {"differences": diffs[:ctx.table.max_reported_diffs], "differences_total": len(diffs)})]


def _sorted(keys):
    try:
        return sorted(keys, key=lambda k: (k is None, k))
    except TypeError:
        return sorted(keys, key=lambda k: (k is None, str(k)))


# =============================================================================================
# L2 column profiles
# =============================================================================================
def _metric_list(ctx: Context, include_minmax: bool):
    out = []
    for p in ctx.pairs:
        for name, (s_sql, t_sql) in p.metrics(include_minmax).items():
            out.append((p, name, s_sql, t_sql))
    return out


def check_column_profile(ctx: Context) -> List[CheckResult]:
    metrics = _metric_list(ctx, include_minmax=True)
    diffs = []
    for chunk in _chunks(metrics, ctx.table.max_metrics_per_query):
        if not chunk:
            continue
        s_rows, t_rows = ctx.both(
            f"SELECT {ctx.hint()}{', '.join(m[2] for m in chunk)} FROM {ctx.src_ref}{ctx.src_where()}",
            f"SELECT {', '.join(m[3] for m in chunk)} FROM {ctx.tgt_ref}{ctx.tgt_where()}",
        )
        for (pair, name, _, _), a, b in zip(chunk, s_rows[0], t_rows[0]):
            if not metric_equal(ctx, pair, name, a, b):
                diffs.append({"column": pair.src.name, "metric": name, "source": a, "target": b})
    cols = sorted({d["column"] for d in diffs})
    status = PASS if not diffs else FAIL
    return [CheckResult(
        "column_profile", status,
        f"{len(ctx.pairs)} columns / {len(metrics)} metrics profiled, {len(diffs)} metric differences"
        + (f" in {', '.join(cols[:10])}" if cols else ""),
        {"differences": diffs})]


# =============================================================================================
# L3 bucket fingerprints and row diff
# =============================================================================================
def bucket_exprs(ctx: Context) -> Optional[Tuple[str, str, str]]:
    b, t = ctx.table.bucket, ctx.table
    btype = b.type
    if btype == "auto":
        if len(t.primary_key) == 1 and ctx.pair(t.primary_key[0]).src.kind == "integer":
            btype, b_col = "mod", t.primary_key[0]
        elif t.partition and t.partition.granularity != "value":
            btype, b_col = "date", t.partition.column
        else:
            return None
    else:
        b_col = b.column or (t.primary_key[0] if t.primary_key else None)
    if btype == "none":
        return None
    if btype == "custom":
        if not (b.oracle_expr and b.starrocks_expr):
            raise ValueError("bucket.type=custom needs oracle_expr and starrocks_expr")
        return b.oracle_expr, b.starrocks_expr, "custom"
    if not b_col:
        raise ValueError(f"bucket.type={btype} needs bucket.column")
    pair = ctx.pair(b_col)
    if btype == "mod":
        return (ORACLE.mod(pair.src_expr(), b.buckets), STARROCKS.mod(pair.tgt_expr(), b.buckets),
                f"MOD({b_col}, {b.buckets})")
    gran = b.granularity
    return (ORACLE.trunc_date(pair.src_expr(), gran), STARROCKS.trunc_date(pair.tgt_expr(), gran),
            f"{gran}({b_col})")


def compute_bucket_mismatches(ctx: Context):
    if "bucket_result" in ctx.cache:
        return ctx.cache["bucket_result"]
    exprs = bucket_exprs(ctx)
    if exprs is None:
        ctx.cache["bucket_result"] = None
        return None
    se, te, desc = exprs
    metrics = _metric_list(ctx, include_minmax=False)
    s_buckets: Dict[Any, Dict[str, Any]] = {}
    t_buckets: Dict[Any, Dict[str, Any]] = {}
    for i, chunk in enumerate(_chunks(metrics, ctx.table.max_metrics_per_query)):
        s_sel = ["COUNT(*)"] + [m[2] for m in chunk]
        t_sel = ["COUNT(*)"] + [m[3] for m in chunk]
        s_rows, t_rows = ctx.both(
            f"SELECT {ctx.hint()}{se}, {', '.join(s_sel)} FROM {ctx.src_ref}{ctx.src_where()} GROUP BY {se}",
            f"SELECT {te}, {', '.join(t_sel)} FROM {ctx.tgt_ref}{ctx.tgt_where()} GROUP BY {te}",
        )
        names = ["__rows"] + [f"{m[0].src.name}.{m[1]}" for m in chunk]
        for rows, target in ((s_rows, s_buckets), (t_rows, t_buckets)):
            for r in rows:
                target.setdefault(normalize_key_part(r[0]), {}).update(zip(names, r[1:]))
    by_name = {f"{m[0].src.name}.{m[1]}": m for m in metrics}
    mismatched = []
    for k in _sorted(set(s_buckets) | set(t_buckets)):
        sv, tv = s_buckets.get(k), t_buckets.get(k)
        if sv is None or tv is None:
            mismatched.append({"bucket": k, "source_rows": (sv or {}).get("__rows", 0),
                               "target_rows": (tv or {}).get("__rows", 0), "metrics": ["__rows"]})
            continue
        bad = []
        for name, a in sv.items():
            b = tv.get(name)
            if name == "__rows":
                if int(a) != int(b or 0):
                    bad.append(name)
            elif not metric_equal(ctx, by_name[name][0], by_name[name][1], a, b):
                bad.append(name)
        if bad:
            mismatched.append({"bucket": k, "source_rows": sv["__rows"], "target_rows": tv["__rows"],
                               "metrics": bad})
    result = {"desc": desc, "exprs": (se, te), "total": len(set(s_buckets) | set(t_buckets)),
              "mismatched": mismatched}
    ctx.cache["bucket_result"] = result
    return result


def check_bucket_fingerprint(ctx: Context) -> List[CheckResult]:
    res = compute_bucket_mismatches(ctx)
    if res is None:
        return [CheckResult("bucket_fingerprint", SKIP,
                            "no bucket expression (needs single integer PK, a date partition or bucket config)")]
    mm = res["mismatched"]
    status = PASS if not mm else FAIL
    return [CheckResult(
        "bucket_fingerprint", status,
        f"{res['total']} buckets by {res['desc']}, {len(mm)} mismatched",
        {"mismatched_buckets": [dict(m, metrics=m["metrics"][:10]) for m in mm[:ctx.table.max_reported_diffs]],
         "mismatched_total": len(mm)})]


def _row_select(ctx: Context):
    pk = ctx.pk_pairs
    pk_names = {p.src.name for p in pk}
    values = [p for p in ctx.pairs if p.src.name not in pk_names]
    s_cols = ", ".join(p.src_expr() for p in pk + values)
    t_cols = ", ".join(p.tgt_expr() for p in pk + values)
    return pk, values, s_cols, t_cols


class RowDiff:
    """Accumulates row-level differences across several batches (buckets, samples)."""

    def __init__(self, ctx: Context, pk: List[ColumnPair], values: List[ColumnPair]):
        self.ctx, self.pk, self.values = ctx, pk, values
        self.limit = ctx.table.max_reported_diffs
        self.compared = self.missing = self.extra = self.changed = 0
        self.dup_source = self.dup_target = 0
        self.per_column: Dict[str, int] = {}
        self.samples: Dict[str, List[Any]] = {"missing_in_target": [], "extra_in_target": [], "changed": []}

    def _norm(self, pair: ColumnPair, v: Any) -> Any:
        string = pair.src.kind in STRING_KINDS
        return normalize(v, "float" if pair.is_float else "",
                         empty_as_null=pair.empty_as_null and string,
                         rtrim=string and pair.src.kind == "char" and pair.rtrim)

    def add(self, src_rows: Iterable[Sequence[Any]], tgt_rows: Iterable[Sequence[Any]], detect_extra=True):
        n = len(self.pk)
        src: Dict[Tuple, Sequence[Any]] = {}
        for r in src_rows:
            k = normalize_key(r[:n])
            if k in src:
                self.dup_source += 1
            src[k] = r[n:]
        seen = set()
        for r in tgt_rows:
            k = normalize_key(r[:n])
            if k in seen:
                self.dup_target += 1
                continue
            seen.add(k)
            s = src.pop(k, None)
            if s is None:
                if detect_extra:
                    self.extra += 1
                    self._sample("extra_in_target", list(k))
                continue
            self.compared += 1
            col_diffs = []
            for pair, a, b in zip(self.values, s, r[n:]):
                na, nb = self._norm(pair, a), self._norm(pair, b)
                tol = self.ctx.rel_tol(pair, self.ctx.settings.float_rel_tol)
                if not values_equal(na, nb, pair.is_float, tol, self.ctx.settings.float_abs_tol):
                    self.per_column[pair.src.name] = self.per_column.get(pair.src.name, 0) + 1
                    col_diffs.append({"column": pair.src.name, "source": a, "target": b})
            if col_diffs:
                self.changed += 1
                self._sample("changed", {"key": list(k), "columns": col_diffs[:10]})
        for k in src:
            self.missing += 1
            self._sample("missing_in_target", list(k))

    def _sample(self, kind: str, item: Any) -> None:
        if len(self.samples[kind]) < self.limit:
            self.samples[kind].append(item)

    @property
    def ok(self) -> bool:
        return not (self.missing or self.extra or self.changed or self.dup_target)

    def summary(self) -> str:
        return (f"{self.compared:,} rows compared, {self.missing:,} missing in target, "
                f"{self.extra:,} extra in target, {self.changed:,} changed, "
                f"{self.dup_target:,} duplicate keys in target")

    def details(self) -> Dict[str, Any]:
        return {"compared": self.compared, "missing_in_target": self.missing, "extra_in_target": self.extra,
                "changed": self.changed, "duplicate_keys_source": self.dup_source,
                "duplicate_keys_target": self.dup_target,
                "changed_by_column": dict(sorted(self.per_column.items(), key=lambda kv: -kv[1])),
                "samples": self.samples}


def _fetch_both(ctx: Context, s_sql, t_sql, s_params=None, t_params=None):
    fs = ctx._pool.submit(lambda: list(ctx.src.iter_rows(s_sql, s_params)))
    ft = ctx._pool.submit(lambda: list(ctx.tgt.iter_rows(t_sql, t_params)))
    return fs.result(), ft.result()


def check_row_diff(ctx: Context) -> List[CheckResult]:
    mode = ctx.table.row_compare
    if mode == "none":
        return [CheckResult("row_diff", SKIP, "row_compare: none")]
    pk, values, s_cols, t_cols = _row_select(ctx)
    diff = RowDiff(ctx, pk, values)
    extra: Dict[str, Any] = {"mode": mode}

    if mode == "full":
        s_count, _ = row_counts(ctx)
        if s_count > ctx.table.full_max_rows:
            return [CheckResult("row_diff", WARN,
                                f"full compare skipped: {s_count:,} rows > full_max_rows "
                                f"{ctx.table.full_max_rows:,}; use row_compare: bucketed or sample")]
        s_rows, t_rows = _fetch_both(
            ctx,
            f"SELECT {ctx.hint()}{s_cols} FROM {ctx.src_ref}{ctx.src_where()}",
            f"SELECT {t_cols} FROM {ctx.tgt_ref}{ctx.tgt_where()}",
        )
        diff.add(s_rows, t_rows)

    elif mode == "bucketed":
        res = compute_bucket_mismatches(ctx)
        if res is None:
            return [CheckResult("row_diff", WARN,
                                "row_compare: bucketed but no bucket expression; configure bucket "
                                "or use row_compare: sample/full")]
        se, te = res["exprs"]
        mm = res["mismatched"]
        drill = mm[:ctx.table.max_drilldown_buckets]
        extra.update(buckets_total=res["total"], buckets_mismatched=len(mm), buckets_drilled=len(drill))
        if not mm:
            return [CheckResult("row_diff", PASS,
                                f"all {res['total']} bucket fingerprints match; no drill-down needed", extra)]
        for m in drill:
            key = m["bucket"]
            if key is None:
                s_cond, t_cond, sp, tp = f"{se} IS NULL", f"{te} IS NULL", None, None
            else:
                s_cond, t_cond, sp, tp = f"{se} = {ORACLE.param(0)}", f"{te} = {STARROCKS.param(0)}", [key], [key]
            s_rows, t_rows = _fetch_both(
                ctx,
                f"SELECT {ctx.hint()}{s_cols} FROM {ctx.src_ref}{ctx.src_where(s_cond)}",
                f"SELECT {t_cols} FROM {ctx.tgt_ref}{ctx.tgt_where(t_cond)}",
                sp, tp,
            )
            diff.add(s_rows, t_rows)
        if len(mm) > len(drill):
            extra["note"] = (f"only {len(drill)} of {len(mm)} mismatched buckets drilled into "
                             "(max_drilldown_buckets)")

    elif mode == "sample":
        s_rows = list(ctx.src.iter_rows(
            f"SELECT {ctx.hint()}{s_cols} FROM "
            f"{ORACLE.table_ref(ctx.table.source, ctx.scn, ctx.table.sample_percent)}"
            f"{ctx.src_where()} FETCH FIRST {int(ctx.table.sample_max_rows)} ROWS ONLY"))
        extra["sampled_rows"] = len(s_rows)
        n = len(pk)
        t_rows: List[Sequence[Any]] = []
        for chunk in _chunks(s_rows, 200):
            if not chunk:
                continue
            keys = [normalize_key(r[:n]) for r in chunk]
            if n == 1:
                cond = f"{pk[0].tgt_expr()} IN ({', '.join(['%s'] * len(keys))})"
                params = [k[0] for k in keys]
            else:
                one = "(" + " AND ".join(f"{p.tgt_expr()} = %s" for p in pk) + ")"
                cond = " OR ".join([one] * len(keys))
                params = [v for k in keys for v in k]
            t_rows.extend(ctx.tgt.iter_rows(
                f"SELECT {t_cols} FROM {ctx.tgt_ref}{ctx.tgt_where(cond)}", params))
        diff.add(s_rows, t_rows, detect_extra=False)
        extra["note"] = "sample mode cannot detect rows that exist only in the target"

    status = PASS if diff.ok else FAIL
    return [CheckResult("row_diff", status, diff.summary(), {**extra, **diff.details()})]


# =============================================================================================
# L4 target integrity and business checks
# =============================================================================================
def check_target_pk_unique(ctx: Context) -> List[CheckResult]:
    cols = [STARROCKS.q(p.tgt.name) for p in ctx.pk_pairs]
    dup = ctx.tgt.scalar(
        f"SELECT COUNT(*) FROM (SELECT {', '.join(cols)} FROM {ctx.tgt_ref}{ctx.tgt_where()} "
        f"GROUP BY {', '.join(cols)} HAVING COUNT(*) > 1) d")
    nulls = ctx.tgt.scalar(
        f"SELECT COUNT(*) FROM {ctx.tgt_ref}{ctx.tgt_where(' OR '.join(c + ' IS NULL' for c in cols))}")
    dup, nulls = int(dup or 0), int(nulls or 0)
    status = PASS if dup == 0 and nulls == 0 else FAIL
    return [CheckResult("target_pk_unique", status,
                        f"{dup:,} duplicated keys, {nulls:,} rows with NULL key in target",
                        {"duplicated_keys": dup, "null_keys": nulls})]


def check_custom(ctx: Context) -> List[CheckResult]:
    if not ctx.table.custom_checks:
        return [CheckResult("custom", SKIP, "no custom checks configured")]
    out = []
    for c in ctx.table.custom_checks:
        name = f"custom:{c.name}"
        t0 = time.time()
        try:
            s_rows, t_rows = ctx.both(
                c.oracle_sql.format(source=ctx.src_ref, target=ctx.tgt_ref),
                c.starrocks_sql.format(source=ctx.src_ref, target=ctx.tgt_ref),
            )
            s_vals = list(s_rows[0]) if s_rows else []
            t_vals = list(t_rows[0]) if t_rows else []
            ok = len(s_vals) == len(t_vals) and all(
                _custom_equal(a, b, c.tolerance, ctx.settings.float_abs_tol) for a, b in zip(s_vals, t_vals))
            out.append(CheckResult(name, PASS if ok else FAIL,
                                   f"source={jsonable(s_vals)} target={jsonable(t_vals)}",
                                   {"source": s_vals, "target": t_vals, "tolerance": c.tolerance},
                                   time.time() - t0))
        except Exception as exc:
            out.append(CheckResult(name, ERROR, f"{type(exc).__name__}: {exc}", seconds=time.time() - t0))
    return out


def _custom_equal(a, b, rel_tol: float, abs_tol: float) -> bool:
    try:
        na, nb = as_number(a), as_number(b)
    except Exception:
        return normalize(a) == normalize(b)
    if rel_tol:
        return values_equal(na, nb, True, rel_tol, abs_tol)
    return na == nb


CHECKS: Dict[str, Callable[[Context], List[CheckResult]]] = {
    "schema": check_schema,
    "number_fit": check_number_fit,
    "comments": check_comments,
    "row_count": check_row_count,
    "partition_counts": check_partition_counts,
    "column_profile": check_column_profile,
    "bucket_fingerprint": check_bucket_fingerprint,
    "row_diff": check_row_diff,
    "target_pk_unique": check_target_pk_unique,
    "custom": check_custom,
}
