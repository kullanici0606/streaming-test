"""Schema discovery, type classification, Oracle->Iceberg compatibility rules and column pairing."""
from __future__ import annotations

import fnmatch
import logging
import re
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple

from .config import TableConfig
from .dialects import ORACLE, STARROCKS
from .normalize import as_number

log = logging.getLogger(__name__)

PASS, WARN, FAIL = "PASS", "WARN", "FAIL"

# Source kinds (Oracle) that have value checks. "other" columns are excluded with a WARN.
NUMERIC_KINDS = {"integer", "decimal", "float"}
STRING_KINDS = {"string", "char", "clob"}
TIME_KINDS = {"datetime", "datetime_tz", "datetime_ltz"}
BINARY_KINDS = {"raw", "blob"}


@dataclass
class Column:
    name: str
    type: str                 # raw type as reported by the engine
    base: str                 # normalised base type, upper case
    precision: Optional[int] = None
    scale: Optional[int] = None
    length: Optional[int] = None
    nullable: bool = True
    kind: str = "other"


def _int(v) -> Optional[int]:
    return None if v is None else int(v)


def classify_oracle(base: str, precision: Optional[int], scale: Optional[int]) -> str:
    if base == "NUMBER":
        if precision is not None and (scale or 0) == 0:
            return "integer"
        return "decimal"
    if base in ("FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE"):
        return "float"
    if base in ("CHAR", "NCHAR"):
        return "char"
    if base in ("VARCHAR2", "NVARCHAR2", "VARCHAR", "LONG"):
        return "string"
    if base in ("CLOB", "NCLOB"):
        return "clob"
    if base in ("DATE", "TIMESTAMP"):
        return "datetime"
    if base == "TIMESTAMP WITH TIME ZONE":
        return "datetime_tz"
    if base == "TIMESTAMP WITH LOCAL TIME ZONE":
        return "datetime_ltz"
    if base in ("RAW", "LONG RAW"):
        return "raw"
    if base == "BLOB":
        return "blob"
    return "other"


def oracle_column(name, data_type, precision, scale, char_length, nullable) -> Column:
    raw = str(data_type)
    base = re.sub(r"\(\d+\)", "", raw).strip().upper()
    ts_precision = None
    m = re.match(r"TIMESTAMP\((\d+)\)", raw.upper())
    if m:
        ts_precision = int(m.group(1))
    precision, scale = _int(precision), _int(scale)
    col = Column(
        name=name, type=raw, base=base,
        precision=ts_precision if base.startswith("TIMESTAMP") else precision,
        scale=scale, length=_int(char_length) or None, nullable=(nullable != "N"),
    )
    col.kind = classify_oracle(base, precision, scale)
    return col


_SR_TYPE_RE = re.compile(r"^([a-z][a-z0-9_ ]*?)\s*(?:\((\d+)(?:\s*,\s*(\d+))?\))?$")
_SR_DECIMAL_RE = re.compile(r"^decimal(?:v?\d+)?$")   # decimal, decimal32/64/128, decimalv2/v3


def classify_starrocks(base: str) -> str:
    if base in ("tinyint", "smallint", "int", "integer", "bigint", "largeint"):
        return "integer"
    if base.startswith("decimal"):
        return "decimal"
    if base in ("float", "double"):
        return "float"
    if base in ("varchar", "char", "string", "text"):
        return "string"
    if base == "date":
        return "date"
    if base in ("datetime", "timestamp"):
        return "datetime"
    if base == "boolean":
        return "boolean"
    if base in ("varbinary", "binary"):
        return "binary"
    return "other"


def starrocks_column(name, type_str, null) -> Column:
    t = str(type_str).strip().lower()
    m = _SR_TYPE_RE.match(t)
    if m:
        base, p, s = m.group(1).strip(), _int(m.group(2)), _int(m.group(3))
        if _SR_DECIMAL_RE.match(base):
            base = "decimal"
    else:  # array<...>, map<...>, struct<...>
        base, p, s = t, None, None
    col = Column(name=name, type=str(type_str), base=base, nullable=str(null).upper() != "NO")
    if base in ("varchar", "char"):
        col.length = p
    else:
        col.precision, col.scale = p, s
    col.kind = classify_starrocks(base)
    return col


def fetch_oracle_columns(conn, source: str) -> List[Column]:
    owner, table = source.split(".", 1)
    _, rows = conn.query(
        "SELECT column_name, data_type, data_precision, data_scale, char_length, nullable "
        "FROM all_tab_columns WHERE owner = :1 AND table_name = :2 ORDER BY column_id",
        [owner.strip('"').upper(), table.strip('"').upper()],
    )
    if not rows:
        raise RuntimeError(f"Oracle table {source} not found or not visible to the validation user")
    return [oracle_column(*r) for r in rows]


def fetch_starrocks_columns(conn, target_ref: str) -> List[Column]:
    _, rows = conn.query(f"DESC {target_ref.split(' FOR VERSION')[0]}")
    if not rows:
        raise RuntimeError(f"StarRocks table {target_ref} not found")
    return [starrocks_column(r[0], r[1], r[2]) for r in rows]


# --- comments ---------------------------------------------------------------------------------------
@dataclass
class Comments:
    table: Optional[str]                 # None: not available from this engine
    columns: Optional[Dict[str, str]]    # column name -> comment ('' when empty); None: not available


def normalize_comment(text: Any) -> str:
    """None and '' are the same; whitespace runs (including newlines) collapse to one space."""
    return " ".join(str(text).split()) if text is not None else ""


def fetch_oracle_comments(conn, source: str) -> Comments:
    owner, table = (p.strip('"').upper() for p in source.split(".", 1))
    _, rows = conn.query("SELECT comments FROM all_tab_comments WHERE owner = :1 AND table_name = :2",
                         [owner, table])
    _, col_rows = conn.query("SELECT column_name, comments FROM all_col_comments "
                             "WHERE owner = :1 AND table_name = :2", [owner, table])
    return Comments(table=normalize_comment(rows[0][0]) if rows else "",
                    columns={name: normalize_comment(c) for name, c in col_rows})


_SR_STRING = r"(['\"])((?:\\.|(?!\1).)*)\1"
_SR_TABLE_COMMENT_RE = re.compile(r"^\s*COMMENT\s*" + _SR_STRING, re.I | re.M | re.S)
_SR_PROP_COMMENT_RE = re.compile(r"(['\"])comment\1\s*=\s*" + _SR_STRING.replace("\\1", "\\2"), re.I | re.S)


def _unescape(s: str) -> str:
    return re.sub(r"\\(.)", r"\1", s)


def parse_table_comment(create_sql: str) -> str:
    """Table comment from SHOW CREATE TABLE: a COMMENT clause or a "comment" property after the column list."""
    end = create_sql.find("\n)")                     # the column list ends at a line starting with ')'
    tail = create_sql[end + 2:] if end >= 0 else create_sql
    m = _SR_TABLE_COMMENT_RE.search(tail)
    if m:
        return normalize_comment(_unescape(m.group(2)))
    m = _SR_PROP_COMMENT_RE.search(tail)
    return normalize_comment(_unescape(m.group(3))) if m else ""


def fetch_starrocks_comments(conn, target_ref: str) -> Comments:
    ref = target_ref.split(" FOR VERSION")[0]
    columns = table = None
    try:
        cols, rows = conn.query(f"SHOW FULL COLUMNS FROM {ref}")
        idx = {c.lower(): i for i, c in enumerate(cols)}
        if "comment" in idx:
            columns = {r[idx.get("field", 0)]: normalize_comment(r[idx["comment"]]) for r in rows}
    except Exception as exc:  # older versions / catalogs without comment support
        log.warning("SHOW FULL COLUMNS failed on %s: %s", ref, exc)
    try:
        _, rows = conn.query(f"SHOW CREATE TABLE {ref}")
        if rows:
            table = parse_table_comment(str(rows[0][-1]))
    except Exception as exc:
        log.warning("SHOW CREATE TABLE failed on %s: %s", ref, exc)
    return Comments(table=table, columns=columns)


_INT_DIGITS = {"tinyint": 2, "smallint": 4, "int": 9, "integer": 9, "bigint": 18, "largeint": 38}


def compatibility(src: Column, tgt: Column) -> Tuple[str, str]:
    """Return (status, message) for mapping an Oracle column to a target column."""
    sk, tk = src.kind, tgt.kind
    if sk == "other":
        return WARN, f"Oracle type {src.type} has no automatic value checks; verify manually"
    if tk == "other":
        return FAIL, f"target type {tgt.type} not supported for {src.type}"

    if sk == "integer":
        p = src.precision or 38
        if tk == "integer":
            if p > _INT_DIGITS.get(tgt.base, 38):
                return FAIL, f"NUMBER({p}) may overflow {tgt.base}"
            return PASS, ""
        if tk == "decimal":
            if (tgt.precision or 38) - (tgt.scale or 0) < p:
                return FAIL, f"NUMBER({p}) does not fit {tgt.type}"
            return PASS, ""
        if tk == "float":
            return WARN, f"NUMBER({p}) stored as {tgt.base}: precision loss above 15 digits"
        if tk == "boolean":
            return WARN, f"NUMBER({p}) mapped to boolean; ensure only 0/1 values exist"
        return FAIL, f"NUMBER({p}) mapped to {tgt.type}"

    if sk == "decimal":
        if src.precision is None:
            if tk in ("decimal", "integer"):
                return PASS, ""      # scale and range are checked against the data by number_fit
            if tk == "float":
                return WARN, (f"Oracle NUMBER without precision mapped to {tgt.type}; "
                              "profile/fingerprint checks must confirm no rounding")
            return FAIL, f"NUMBER mapped to {tgt.type}"
        p, s = src.precision, src.scale or 0
        if tk == "decimal":
            tp, ts = tgt.precision or 38, tgt.scale or 0
            if ts < s:
                return FAIL, f"scale loss: NUMBER({p},{s}) -> {tgt.type}"
            if tp - ts < p - s:
                return FAIL, f"integer digits overflow: NUMBER({p},{s}) -> {tgt.type}"
            return PASS, ""
        if tk == "float":
            return WARN, f"NUMBER({p},{s}) stored as {tgt.base}: inexact decimal values"
        if tk == "integer":
            return FAIL, f"NUMBER({p},{s}) mapped to integer type {tgt.base}: fraction lost"
        return FAIL, f"NUMBER({p},{s}) mapped to {tgt.type}"

    if sk == "float":
        if tk == "float":
            if src.base == "BINARY_DOUBLE" and tgt.base == "float":
                return WARN, "BINARY_DOUBLE stored as 32-bit float"
            return PASS, ""
        if tk == "decimal":
            return WARN, f"{src.type} stored as {tgt.type}; check for rounding"
        return FAIL, f"{src.type} mapped to {tgt.type}"

    if sk in STRING_KINDS:
        if tk != "string":
            return FAIL, f"{src.type} mapped to {tgt.type}"
        if tgt.length and src.length and tgt.length < src.length:
            return FAIL, f"possible truncation: {src.type}({src.length}) -> {tgt.type}"
        return PASS, ""

    if sk in TIME_KINDS:
        if tk == "datetime":
            if src.base.startswith("TIMESTAMP") and (src.precision or 6) > 6:
                return WARN, f"{src.type}: sub-microsecond precision is truncated in Iceberg"
            return PASS, ""
        if tk == "date":
            return WARN, (f"{src.type} mapped to DATE: time of day is dropped "
                          "(fingerprint seconds_of_day will show it if non-midnight values exist)")
        return FAIL, f"{src.type} mapped to {tgt.type}"

    if sk in BINARY_KINDS:
        if tk == "binary":
            return PASS, ""
        return FAIL, f"{src.type} mapped to {tgt.type}"

    return FAIL, f"unhandled mapping {src.type} -> {tgt.type}"


# --- number_fit: the target scale must equal the scale the Oracle NUMBER needs ---------------------
NUMBER_FIT_OK, DEVIATION, DATA_LOSS, NO_DATA, UNKNOWN_TARGET = "ok", "deviation", "data_loss", "no_data", "unknown"

_INT_RANGE = {"tinyint": 7, "smallint": 15, "int": 31, "integer": 31, "bigint": 63, "largeint": 127}


def number_fit_applies(src: Column, tgt: Column) -> bool:
    """Oracle NUMBER (any precision) stored as an integer or decimal type. Floats keep the schema rules."""
    return src.base == "NUMBER" and tgt.kind in ("integer", "decimal")


def needs_profile(src: Column) -> bool:
    """Plain NUMBER, INTEGER, NUMBER(*,s): no declared precision, so the range (and maybe the scale) comes from the data."""
    return src.precision is None


def target_scale(tgt: Column) -> Optional[int]:
    if tgt.kind == "integer":
        return 0
    if tgt.precision is None:
        return None              # e.g. a type spelling we could not parse
    return tgt.scale or 0


def type_key(col: Column) -> Tuple[str, Optional[int], Optional[int]]:
    """Identity of a StarRocks type for comparing an accepted_types entry with the actual type."""
    if col.kind == "decimal":
        return "decimal", col.precision, col.scale or 0
    return col.base, col.precision, col.scale


def _fits(tgt: Column, lo: Decimal, hi: Decimal) -> bool:
    if tgt.kind == "integer":
        bits = _INT_RANGE.get(tgt.base, 63)
        return -(2 ** bits) <= lo and hi <= 2 ** bits - 1
    limit = Decimal(10) ** (tgt.precision - (tgt.scale or 0))
    return abs(lo) < limit and abs(hi) < limit


def number_fit(src: Column, tgt: Column, profile: Optional[Dict[str, Any]] = None) -> Tuple[str, str, Dict[str, Any]]:
    """Return (finding, message, info) for one NUMBER column.

    ``profile`` is required when ``needs_profile(src)``: {"non_null", "min", "max", "scale"}, where
    "scale" is the largest number of decimals in the data (target scale + 1 means "more than that"),
    or None when the declared scale is used.
    """
    ts = target_scale(tgt)
    info: Dict[str, Any] = {"target_scale": ts}
    if ts is None:
        return UNKNOWN_TARGET, f"cannot read the scale of target type {tgt.type}", info
    declared = None if src.scale is None else max(src.scale, 0)
    if needs_profile(src):
        if profile is None:
            raise ValueError(f"number_fit needs a data profile for {src.name}")
        if not profile.get("non_null"):
            return NO_DATA, "no non-null values to profile", info
        lo, hi = as_number(profile["min"]), as_number(profile["max"])
        needed = declared if declared is not None else int(profile["scale"])
        info.update(needed_scale=needed, min=lo, max=hi)
        if needed > ts:
            what = f"more than {ts}" if declared is None and needed == ts + 1 else str(needed)
            return DATA_LOSS, f"values have {what} decimals, {tgt.type} keeps {ts}", info
        if not _fits(tgt, lo, hi):
            return DATA_LOSS, f"values from {lo} to {hi} do not fit {tgt.type}", info
    else:
        needed = declared or 0
        info["needed_scale"] = needed
        if needed > ts:
            return DATA_LOSS, f"scale loss: {src.type}({src.precision},{src.scale}) -> {tgt.type}", info
    if ts > needed:
        return DEVIATION, f"uses {ts} decimals, needs {needed}", info
    return NUMBER_FIT_OK, "", info


@dataclass
class ColumnPair:
    src: Column
    tgt: Column
    rtrim: bool
    empty_as_null: bool

    @property
    def is_float(self) -> bool:
        return self.src.kind == "float" or self.tgt.kind == "float"

    @property
    def checkable(self) -> bool:
        return self.src.kind != "other" and self.tgt.kind != "other"

    # --- value expressions used in SELECT lists and aggregates -------------------------------
    def src_expr(self) -> str:
        e = ORACLE.q(self.src.name)
        if self.src.kind == "datetime_tz":
            e = f"SYS_EXTRACT_UTC({e})"       # session TZ is UTC, so LTZ is already UTC
        elif self.src.kind == "char" and self.rtrim:
            e = f"RTRIM({e})"
        return e

    def tgt_expr(self) -> str:
        e = STARROCKS.q(self.tgt.name)
        if self.src.kind in STRING_KINDS and self.tgt.kind == "string":
            if self.src.kind == "char" and self.rtrim:
                e = f"RTRIM({e})"
            if self.empty_as_null:
                e = f"NULLIF({e}, '')"
        elif self.tgt.kind == "boolean":
            e = f"CAST({e} AS INT)"
        return e

    # --- aggregate metrics: name -> (oracle_sql, starrocks_sql) --------------------------------
    def metrics(self, include_minmax: bool = True) -> Dict[str, Tuple[str, str]]:
        s, t = self.src_expr(), self.tgt_expr()
        out = {"non_null": (ORACLE.count_not_null(s), STARROCKS.count_not_null(t))}
        kind = self.src.kind
        if kind in NUMERIC_KINDS:
            out["sum"] = (f"SUM({s})", f"SUM({t})")
            if include_minmax:
                out["min"] = (f"MIN({s})", f"MIN({t})")
                out["max"] = (f"MAX({s})", f"MAX({t})")
        elif kind in STRING_KINDS:
            sl, tl = ORACLE.char_length(s), STARROCKS.char_length(t)
            out["len_sum"] = (f"SUM({sl})", f"SUM({tl})")
            if include_minmax:
                out["len_min"] = (f"MIN({sl})", f"MIN({tl})")
                out["len_max"] = (f"MAX({sl})", f"MAX({tl})")
        elif kind in TIME_KINDS:
            out["day_sum"] = (f"SUM({ORACLE.day_number(s)})", f"SUM({STARROCKS.day_number(t)})")
            out["sec_sum"] = (f"SUM({ORACLE.seconds_of_day(s)})", f"SUM({STARROCKS.seconds_of_day(t)})")
            if include_minmax:
                out["min"] = (f"MIN({s})", f"MIN({t})")
                out["max"] = (f"MAX({s})", f"MAX({t})")
        elif kind in BINARY_KINDS:
            out["len_sum"] = (f"SUM({ORACLE.binary_length(s, self.src.base)})",
                              f"SUM({STARROCKS.binary_length(t, self.src.base)})")
        return out


@dataclass
class SchemaMatch:
    pairs: List[ColumnPair]
    missing_in_target: List[str]
    extra_in_target: List[str]
    excluded: List[str]
    ignored_in_target: List[str] = field(default_factory=list)   # skipped by ignore_target_columns


def match_columns(table: TableConfig, src_cols: List[Column], tgt_cols: List[Column]) -> SchemaMatch:
    by_lower = {c.name.lower(): c for c in tgt_cols}
    used = set()
    pairs, missing, excluded = [], [], []
    for sc in src_cols:
        tname = table.column_map.get(sc.name.upper(), sc.name)
        if sc.name.upper() in table.exclude_columns:
            excluded.append(sc.name)
            used.add(tname.lower())
            continue
        tc = by_lower.get(tname.lower())
        if tc is None:
            missing.append(sc.name)
            continue
        used.add(tc.name.lower())
        pairs.append(ColumnPair(sc, tc, rtrim=table.rtrim_char, empty_as_null=table.empty_string_as_null))
    patterns = [p.lower() for p in table.ignore_target_columns]
    extra, ignored = [], []
    for c in tgt_cols:
        if c.name.lower() in used:
            continue
        (ignored if any(fnmatch.fnmatchcase(c.name.lower(), p) for p in patterns) else extra).append(c.name)
    return SchemaMatch(pairs, missing, extra, excluded, ignored)
