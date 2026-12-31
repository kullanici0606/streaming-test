"""SQL dialect helpers for Oracle and StarRocks.

All aggregate expressions are chosen so that both engines return the *same number* for the same data
(no engine-specific hashing or text formatting is compared).
"""
from __future__ import annotations

from typing import Optional

_GRAN = {"day": ("DD", "day"), "month": ("MM", "month"), "year": ("YYYY", "year")}


class Dialect:
    name = ""

    def q(self, ident: str) -> str:
        raise NotImplementedError

    def param(self, i: int) -> str:
        raise NotImplementedError

    def hint(self, hint: Optional[str]) -> str:
        return ""

    def char_length(self, expr: str) -> str:
        raise NotImplementedError

    def binary_length(self, expr: str, source_base: str) -> str:
        raise NotImplementedError

    def day_number(self, expr: str) -> str:
        """Whole days since 1970-01-01 (time of day ignored)."""
        raise NotImplementedError

    def seconds_of_day(self, expr: str) -> str:
        """Seconds since midnight, fractional seconds truncated."""
        raise NotImplementedError

    def trunc_date(self, expr: str, granularity: str) -> str:
        raise NotImplementedError

    def mod(self, expr: str, n: int) -> str:
        return f"MOD({expr}, {int(n)})"

    @staticmethod
    def count_not_null(expr: str) -> str:
        # works for LOB columns too (COUNT(lob) is not allowed everywhere)
        return f"SUM(CASE WHEN {expr} IS NOT NULL THEN 1 ELSE 0 END)"


class OracleDialect(Dialect):
    name = "oracle"

    def q(self, ident):
        return '"' + ident.replace('"', '""') + '"'

    def param(self, i):
        return f":{i + 1}"

    def hint(self, hint):
        return f"/*+ {hint} */ " if hint else ""

    def table_ref(self, source: str, scn: Optional[int], sample_percent: Optional[float] = None) -> str:
        ref = source
        if sample_percent:
            ref += f" SAMPLE ({float(sample_percent)})"
        if scn:
            ref += f" AS OF SCN {int(scn)}"
        return ref

    def char_length(self, expr):
        return f"LENGTH({expr})"

    def binary_length(self, expr, source_base):
        if source_base == "BLOB":
            return f"DBMS_LOB.GETLENGTH({expr})"
        return f"UTL_RAW.LENGTH({expr})"

    def day_number(self, expr):
        return f"(TRUNC({expr}) - DATE '1970-01-01')"

    def seconds_of_day(self, expr):
        return f"TO_NUMBER(TO_CHAR({expr}, 'SSSSS'))"

    def trunc_date(self, expr, granularity):
        return f"TRUNC({expr}, '{_GRAN[granularity][0]}')"

    def needed_scale(self, expr: str, max_scale: int) -> str:
        """Largest number of decimals used by a NUMBER column, capped at max_scale + 1 ("more than")."""
        whens = " ".join(f"WHEN {expr} = TRUNC({expr}, {k}) THEN {k}" for k in range(int(max_scale) + 1))
        # the IS NULL branch matters: a NULL fails every = test and would land in ELSE
        return f"MAX(CASE WHEN {expr} IS NULL THEN NULL {whens} ELSE {int(max_scale) + 1} END)"


class StarRocksDialect(Dialect):
    name = "starrocks"

    def q(self, ident):
        return "`" + ident.replace("`", "``") + "`"

    def param(self, i):
        return "%s"

    def table_ref(self, target: str, catalog: str, snapshot_id: Optional[int]) -> str:
        parts = target.split(".")
        if len(parts) == 2:
            parts = [catalog] + parts
        if len(parts) != 3:
            raise ValueError(f"target must be db.table or catalog.db.table, got {target!r}")
        ref = ".".join(self.q(p) for p in parts)
        if snapshot_id:
            ref += f" FOR VERSION AS OF {int(snapshot_id)}"
        return ref

    def char_length(self, expr):
        return f"CHAR_LENGTH({expr})"

    def binary_length(self, expr, source_base):
        return f"LENGTH({expr})"

    def day_number(self, expr):
        return f"DATEDIFF({expr}, '1970-01-01')"

    def seconds_of_day(self, expr):
        return f"(HOUR({expr}) * 3600 + MINUTE({expr}) * 60 + SECOND({expr}))"

    def trunc_date(self, expr, granularity):
        return f"DATE_TRUNC('{_GRAN[granularity][1]}', {expr})"


ORACLE = OracleDialect()
STARROCKS = StarRocksDialect()
