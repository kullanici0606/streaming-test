"""Configuration loading: YAML file with ${ENV_VAR} interpolation, table defaults merged per table."""
from __future__ import annotations

import glob
import os
import re
from dataclasses import MISSING, dataclass, field, fields
from typing import Any, Dict, List, Optional

import yaml

ALL_CHECKS = [
    "schema",
    "number_fit",
    "comments",
    "row_count",
    "partition_counts",
    "column_profile",
    "bucket_fingerprint",
    "row_diff",
    "target_pk_unique",
    "custom",
]

_ENV_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


class ConfigError(ValueError):
    pass


def _interpolate(value: Any) -> Any:
    if isinstance(value, str):
        def repl(m: re.Match) -> str:
            name, default = m.group(1), m.group(2)
            if name in os.environ:
                return os.environ[name]
            if default is not None:
                return default
            raise ConfigError(f"Environment variable {name} is not set")
        return _ENV_RE.sub(repl, value)
    if isinstance(value, dict):
        return {k: _interpolate(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_interpolate(v) for v in value]
    return value


def _build(cls, data: Dict[str, Any], where: str):
    known = {f.name for f in fields(cls)}
    unknown = set(data) - known
    if unknown:
        raise ConfigError(f"{where}: unknown keys {sorted(unknown)}")
    missing = {f.name for f in fields(cls) if f.default is MISSING and f.default_factory is MISSING} - set(data)
    if missing:
        raise ConfigError(f"{where}: missing keys {sorted(missing)}")
    return cls(**data)


@dataclass
class OracleConn:
    dsn: str
    user: str
    password: str
    thick_mode: bool = False
    lib_dir: Optional[str] = None


@dataclass
class StarRocksConn:
    host: str
    user: str
    password: str
    catalog: str
    port: int = 9030


@dataclass
class PartitionSpec:
    column: str                      # Oracle column name; target name resolved via column mapping
    granularity: str = "day"         # day | month | year | value


@dataclass
class BucketSpec:
    type: str = "auto"               # auto | mod | date | custom | none
    column: Optional[str] = None     # Oracle column name (mod/date)
    buckets: int = 1024              # for mod
    granularity: str = "day"         # for date
    oracle_expr: Optional[str] = None      # for custom
    starrocks_expr: Optional[str] = None   # for custom


@dataclass
class CustomCheck:
    name: str
    oracle_sql: str
    starrocks_sql: str
    tolerance: float = 0.0           # relative tolerance for numeric values


@dataclass
class AcceptedType:
    target_type: str                 # exact Iceberg type the acceptance is for, e.g. "decimal(38,10)"
    reason: str                      # why it is acceptable (ticket reference), shown in the report
    approved_by: Optional[str] = None

    def __post_init__(self) -> None:
        if not str(self.target_type or "").strip() or not str(self.reason or "").strip():
            raise ConfigError("accepted_types entries need a non-empty target_type and reason")


@dataclass
class TableConfig:
    name: str
    source: str                      # OWNER.TABLE in Oracle
    target: str                      # db.table or catalog.db.table in StarRocks
    primary_key: List[str] = field(default_factory=list)   # Oracle column names
    checks: List[str] = field(default_factory=lambda: list(ALL_CHECKS))
    exclude_columns: List[str] = field(default_factory=list)
    ignore_target_columns: List[str] = field(default_factory=list)  # Iceberg-only columns (glob), e.g. _dlt_*
    column_map: Dict[str, str] = field(default_factory=dict)  # ORACLE_COL -> target_col
    float_columns: Dict[str, float] = field(default_factory=dict)  # extra per-column rel tolerance
    partition: Optional[PartitionSpec] = None
    bucket: BucketSpec = field(default_factory=BucketSpec)
    row_compare: str = "bucketed"    # bucketed | sample | full | none
    sample_percent: float = 0.1
    sample_max_rows: int = 10000
    full_max_rows: int = 2_000_000
    max_drilldown_buckets: int = 20
    max_reported_diffs: int = 50
    source_filter: Optional[str] = None
    target_filter: Optional[str] = None
    use_flashback: bool = True
    scn: Optional[int] = None        # None + use_flashback -> current SCN captured at start
    snapshot_id: Optional[int] = None
    empty_string_as_null: bool = True
    rtrim_char: bool = True
    oracle_hint: Optional[str] = None  # e.g. "PARALLEL(8)"
    max_metrics_per_query: int = 400
    custom_checks: List[CustomCheck] = field(default_factory=list)
    accepted_types: Dict[str, AcceptedType] = field(default_factory=dict)  # ORACLE_COL -> accepted type

    def __post_init__(self) -> None:
        self.primary_key = [c.upper() for c in self.primary_key]
        self.exclude_columns = [c.upper() for c in self.exclude_columns]
        self.column_map = {k.upper(): v for k, v in self.column_map.items()}
        self.float_columns = {k.upper(): float(v) for k, v in self.float_columns.items()}
        self.accepted_types = {k.upper(): v for k, v in self.accepted_types.items()}
        bad = set(self.checks) - set(ALL_CHECKS)
        if bad:
            raise ConfigError(f"table {self.name}: unknown checks {sorted(bad)}")
        if self.row_compare not in ("bucketed", "sample", "full", "none"):
            raise ConfigError(f"table {self.name}: invalid row_compare {self.row_compare!r}")
        if self.bucket.type not in ("auto", "mod", "date", "custom", "none"):
            raise ConfigError(f"table {self.name}: invalid bucket.type {self.bucket.type!r}")
        if "." not in self.source:
            raise ConfigError(f"table {self.name}: source must be OWNER.TABLE")


@dataclass
class Settings:
    output_dir: str = "reports"
    fail_on_warn: bool = False
    float_rel_tol: float = 1e-9
    float_abs_tol: float = 1e-9
    sum_rel_tol: float = 1e-6        # sums of float columns
    refresh_target_metadata: bool = False


@dataclass
class Config:
    oracle: OracleConn
    starrocks: StarRocksConn
    settings: Settings
    tables: List[TableConfig]

    def table(self, name: str) -> TableConfig:
        for t in self.tables:
            if t.name == name:
                return t
        raise ConfigError(f"table {name!r} not found in config")


def _table_from_dict(raw: Dict[str, Any]) -> TableConfig:
    data = dict(raw)
    where = f"table {data.get('name', '?')}"
    if data.get("partition"):
        data["partition"] = _build(PartitionSpec, data["partition"], where + ".partition")
    if data.get("bucket"):
        data["bucket"] = _build(BucketSpec, data["bucket"], where + ".bucket")
    data["custom_checks"] = [
        _build(CustomCheck, c, where + ".custom_checks") for c in data.get("custom_checks") or []
    ]
    accepted = data.get("accepted_types") or {}
    if not isinstance(accepted, dict):
        raise ConfigError(f"{where}.accepted_types: expected a mapping COLUMN -> {{target_type, reason}}")
    data["accepted_types"] = {}
    for col, a in accepted.items():
        if not isinstance(a, dict):
            raise ConfigError(f"{where}.accepted_types.{col}: expected {{target_type, reason, approved_by}}")
        data["accepted_types"][col] = _build(AcceptedType, a, f"{where}.accepted_types.{col}")
    return _build(TableConfig, data, where)


def parse_table(raw: Any, defaults: Optional[Dict[str, Any]] = None, where: Optional[str] = None) -> TableConfig:
    """Validate one table entry (a ``tables:`` item or an included file) with the defaults applied."""
    if not isinstance(raw, dict):
        raise ConfigError(f"{where or 'table'}: expected a mapping of table settings")
    defaults = defaults or {}
    merged = {**defaults, **raw}
    for nested in ("bucket", "partition"):
        if isinstance(defaults.get(nested), dict) and isinstance(raw.get(nested), dict):
            merged[nested] = {**defaults[nested], **raw[nested]}
    try:
        return _table_from_dict(merged)
    except ConfigError as exc:
        if where:
            raise ConfigError(f"{where}: {exc}") from None
        raise


def _load_yaml(path: str) -> Any:
    with open(path, encoding="utf-8") as fh:
        return _interpolate(yaml.safe_load(fh))


def load_config(path: str) -> Config:
    raw = _load_yaml(path) or {}
    conns = raw.get("connections") or {}
    if "oracle" not in conns or "starrocks" not in conns:
        raise ConfigError("connections.oracle and connections.starrocks are required")
    defaults = raw.get("defaults") or {}
    if "accepted_types" in defaults:
        raise ConfigError("accepted_types must be set per table, not in defaults")
    tables, origin = [], {}
    entries = [(t, None) for t in raw.get("tables") or []]
    # include: one table per file, e.g. ["tables.d/*.yaml"], relative to this file
    includes = raw.get("include") or []
    if isinstance(includes, str):
        includes = [includes]
    base = os.path.dirname(os.path.abspath(path))
    for pattern in includes:
        for f in sorted(glob.glob(os.path.join(base, str(pattern)))):
            entries.append((_load_yaml(f), os.path.relpath(f, base)))
    for t, src in entries:
        table = parse_table(t, defaults, src)
        if table.name in origin:
            first = origin[table.name] or os.path.basename(path)
            raise ConfigError(f"table name {table.name!r} is used twice ({first} and {src or os.path.basename(path)})")
        origin[table.name] = src
        tables.append(table)
    return Config(
        oracle=_build(OracleConn, conns["oracle"], "connections.oracle"),
        starrocks=_build(StarRocksConn, conns["starrocks"], "connections.starrocks"),
        settings=_build(Settings, raw.get("settings") or {}, "settings"),
        tables=tables,
    )
