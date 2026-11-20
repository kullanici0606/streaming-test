"""Read-only metadata MCP for Oracle, PostgreSQL, MySQL, MSSQL and Iceberg.

Connections are read from .dlt/secrets.toml (dlt layout). Any section under
[destination] or [sources] that has a `credentials` or `iceberg_catalog` key
is a connection, named by its own section key.
"""
import json
import os
import tomllib
from functools import cache
from pathlib import Path

from mcp.server.mcpserver import MCPServer
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import URL, make_url

mcp = MCPServer("dlt-db-schema")


def _secrets_path() -> Path:
    return Path(os.environ.get("DLT_PROJECT_DIR", ".")) / ".dlt" / "secrets.toml"


def _clean(x):
    """Make driver values (Decimal, datetime, LOBs...) JSON-safe."""
    return json.loads(json.dumps(x, default=str))


# ---------- connection discovery ----------

def _connections() -> dict[str, dict]:
    cfg = tomllib.loads(_secrets_path().read_text())
    out: dict[str, dict] = {}

    def walk(node):
        for k, v in node.items():
            if not isinstance(v, dict):
                continue
            if "credentials" in v or "iceberg_catalog" in v:
                out[k] = v
            else:
                walk(v)

    walk({"destination": cfg.get("destination", {}), "sources": cfg.get("sources", {})})
    return out


DRIVERS = {
    "postgres": "postgresql+psycopg",
    "postgresql": "postgresql+psycopg",
    "mysql": "mysql+pymysql",
    "mssql": "mssql+pyodbc",
    "oracle": "oracle+oracledb",
}


def _url(cfg: dict) -> URL:
    creds = cfg["credentials"]
    if isinstance(creds, str):
        u = make_url(creds)
    else:  # dlt dict form
        c = dict(creds)
        u = URL.create(
            c.pop("drivername", cfg.get("destination_type")),
            username=c.pop("username", None), password=c.pop("password", None),
            host=c.pop("host", None), port=c.pop("port", None),
            database=c.pop("database", None),
            query={k: str(v) for k, v in c.items()},  # e.g. driver=ODBC Driver 18...
        )
    if "+" not in u.drivername:  # pin the drivers we install
        u = u.set(drivername=DRIVERS[u.get_backend_name()])
    return u


def _kind(cfg: dict) -> str:
    if "iceberg_catalog" in cfg:
        return "iceberg"
    b = _url(cfg).get_backend_name()
    return "postgresql" if b == "postgres" else b


# ---------- SQL backend ----------

SYSTEM_SCHEMAS = {
    "postgresql": {"pg_catalog", "information_schema", "pg_toast"},
    "mysql": {"mysql", "information_schema", "performance_schema", "sys"},
    "mssql": {"sys", "INFORMATION_SCHEMA", "guest"},
}

PARTITION_SQL = {
    "postgresql": """
        SELECT pg_get_partkeydef(p.oid) AS partition_key,
               c.relname AS partition, pg_get_expr(c.relpartbound, c.oid) AS bound
        FROM pg_class p
        JOIN pg_namespace n ON n.oid = p.relnamespace
        JOIN pg_inherits i ON i.inhparent = p.oid
        JOIN pg_class c ON c.oid = i.inhrelid
        WHERE p.relname = :t AND n.nspname = coalesce(:s, current_schema())
        ORDER BY c.relname""",
    "mysql": """
        SELECT PARTITION_NAME, PARTITION_METHOD, PARTITION_EXPRESSION,
               PARTITION_DESCRIPTION, SUBPARTITION_NAME, TABLE_ROWS
        FROM information_schema.PARTITIONS
        WHERE TABLE_NAME = :t AND TABLE_SCHEMA = coalesce(:s, DATABASE())
          AND PARTITION_NAME IS NOT NULL
        ORDER BY PARTITION_ORDINAL_POSITION""",
    "oracle": """
        SELECT pt.partitioning_type, pt.subpartitioning_type,
               (SELECT LISTAGG(k.column_name, ', ') WITHIN GROUP (ORDER BY k.column_position)
                  FROM all_part_key_columns k
                 WHERE k.owner = pt.owner AND k.name = pt.table_name
                   AND k.object_type = 'TABLE') AS partition_key,
               tp.partition_name, tp.partition_position, tp.high_value, tp.num_rows
        FROM all_part_tables pt
        JOIN all_tab_partitions tp ON tp.table_owner = pt.owner AND tp.table_name = pt.table_name
        WHERE pt.table_name = UPPER(:t)
          AND pt.owner = UPPER(COALESCE(:s, SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')))
        ORDER BY tp.partition_position""",
    "mssql": """
        SELECT p.partition_number, p.rows, ps.name AS partition_scheme,
               pf.name AS partition_function,
               CASE pf.boundary_value_on_right WHEN 1 THEN 'RIGHT' ELSE 'LEFT' END AS range_type,
               col.name AS partition_column,
               CONVERT(nvarchar(4000), prv.value) AS upper_boundary
        FROM sys.tables t
        JOIN sys.schemas s ON s.schema_id = t.schema_id
        JOIN sys.indexes i ON i.object_id = t.object_id AND i.index_id IN (0, 1)
        JOIN sys.partitions p ON p.object_id = t.object_id AND p.index_id = i.index_id
        JOIN sys.partition_schemes ps ON ps.data_space_id = i.data_space_id
        JOIN sys.partition_functions pf ON pf.function_id = ps.function_id
        LEFT JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
                                      AND ic.partition_ordinal = 1
        LEFT JOIN sys.columns col ON col.object_id = ic.object_id AND col.column_id = ic.column_id
        LEFT JOIN sys.partition_range_values prv ON prv.function_id = pf.function_id
                                                AND prv.boundary_id = p.partition_number
        WHERE t.name = :t AND s.name = COALESCE(:s, SCHEMA_NAME())
        ORDER BY p.partition_number""",
}


class Sql:
    def __init__(self, url: URL):
        self.eng = create_engine(url, pool_pre_ping=True, pool_size=2)
        self.kind = self.eng.dialect.name  # oracle | postgresql | mysql | mssql

    def _q(self, sql, **params):
        with self.eng.connect() as c:
            return _clean([dict(r) for r in c.execute(text(sql), params).mappings()])

    def schemas(self):
        if self.kind == "oracle":  # skip SYS, SYSTEM and other Oracle-maintained users
            return [r["username"] for r in self._q(
                "SELECT username FROM all_users WHERE oracle_maintained = 'N' ORDER BY 1")]
        sys_ = SYSTEM_SCHEMAS.get(self.kind, set())
        return [s for s in inspect(self.eng).get_schema_names()
                if s not in sys_ and not (self.kind == "mssql" and s.startswith("db_"))]

    def tables(self, schema):
        i = inspect(self.eng)
        return {"tables": i.get_table_names(schema), "views": i.get_view_names(schema)}

    def describe(self, table, schema):
        i = inspect(self.eng)
        try:
            comment = i.get_table_comment(table, schema).get("text")
        except NotImplementedError:
            comment = None
        return _clean({
            "comment": comment,
            "columns": [{"name": c["name"], "type": str(c["type"]), "nullable": c["nullable"],
                         "default": c.get("default"), "comment": c.get("comment")}
                        for c in i.get_columns(table, schema)],
            "primary_key": i.get_pk_constraint(table, schema),
            "foreign_keys": i.get_foreign_keys(table, schema),
            "unique_constraints": i.get_unique_constraints(table, schema),
            "indexes": i.get_indexes(table, schema),
            "partitions": self.partitions(table, schema),
        })

    def partitions(self, table, schema):
        rows = self._q(PARTITION_SQL[self.kind], t=table, s=schema)
        return {"partitioned": bool(rows), "partitions": rows}


# ---------- Iceberg backend ----------

class Iceberg:
    kind = "iceberg"

    def __init__(self, props: dict):
        from pyiceberg.catalog import load_catalog
        props = dict(props)
        # For a JDBC (type = "sql") catalog the name must match the Java-side catalog name.
        self.cat = load_catalog(props.pop("name", "default"), **props)

    def schemas(self):
        return [".".join(ns) for ns in self.cat.list_namespaces()]

    def tables(self, schema):
        return {"tables": [t[-1] for t in self.cat.list_tables(schema)], "views": []}

    def _load(self, table, schema):
        return self.cat.load_table(f"{schema}.{table}" if schema else table)

    def describe(self, table, schema):
        t = self._load(table, schema)
        s = t.schema()
        return _clean({
            "location": t.location(),
            "columns": [{"name": f.name, "type": str(f.field_type), "nullable": not f.required,
                         "comment": f.doc} for f in s.fields],
            "identifier_fields": [s.find_column_name(i) for i in s.identifier_field_ids],
            "indexes": [],  # Iceberg has none; see sort_order / partitions
            "sort_order": [{"column": s.find_column_name(f.source_id), "transform": str(f.transform),
                            "direction": str(f.direction)} for f in t.sort_order().fields],
            "properties": t.properties,
            "partitions": self.partitions(table, schema, t),
        })

    def partitions(self, table, schema, t=None, limit=200):
        t = t or self._load(table, schema)
        s = t.schema()
        spec = [{"column": s.find_column_name(f.source_id), "transform": str(f.transform),
                 "name": f.name} for f in t.spec().fields]
        values = t.inspect.partitions().slice(0, limit).to_pylist() if spec else []
        return _clean({"partitioned": bool(spec), "spec": spec, "partitions": values})


# ---------- MCP tools ----------

@cache
def _backend(name: str):
    conns = _connections()
    if name not in conns:
        raise ValueError(f"Unknown connection '{name}'. Call list_connections.")
    cfg = conns[name]
    return Iceberg(cfg["iceberg_catalog"]) if "iceberg_catalog" in cfg else Sql(_url(cfg))


@mcp.tool()
def list_connections() -> list[dict]:
    """Connection names from .dlt/secrets.toml and their database type."""
    return [{"name": n, "type": _kind(c)} for n, c in _connections().items()]


@mcp.tool()
def list_schemas(connection: str) -> list[str]:
    """User schemas (Iceberg: namespaces) for a connection."""
    return _backend(connection).schemas()


@mcp.tool()
def list_tables(connection: str, schema: str | None = None) -> dict:
    """Tables and views in a schema (default schema if omitted)."""
    return _backend(connection).tables(schema)


@mcp.tool()
def describe_table(connection: str, table: str, schema: str | None = None) -> dict:
    """Columns, types, keys, indexes and partitions of a table."""
    return _backend(connection).describe(table, schema)


@mcp.tool()
def get_partitions(connection: str, table: str, schema: str | None = None) -> dict:
    """Partitioning scheme and partitions of a table."""
    return _backend(connection).partitions(table, schema)


def main():
    mcp.run()


if __name__ == "__main__":
    main()
