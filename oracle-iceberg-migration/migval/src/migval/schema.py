"""Schema discovery, type classification, Oracle->Iceberg compatibility rules and column pairing."""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from .config import TableConfig
from .dialects import ORACLE, STARROCKS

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


_SR_TYPE_RE = re.compile(r"^([a-z_ ]+?)\s*(?:\((\d+)(?:\s*,\s*(\d+))?\))?$")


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
            if tk in ("decimal", "integer", "float"):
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
    extra = [c.name for c in tgt_cols if c.name.lower() not in used]
    return SchemaMatch(pairs, missing, extra, excluded)
