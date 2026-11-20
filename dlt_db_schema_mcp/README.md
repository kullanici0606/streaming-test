# dlt-db-schema-mcp

Read-only MCP server for table metadata (columns, types, keys, indexes,
partitions). It uses the named connections in a dlt project's
`.dlt/secrets.toml`.

Supported: Oracle (19c), PostgreSQL, MySQL, MSSQL, Iceberg (JDBC and REST catalogs).

## Tools

| Tool | Args |
|---|---|
| `list_connections` | none |
| `list_schemas` | `connection` |
| `list_tables` | `connection, schema?` |
| `describe_table` | `connection, table, schema?` |
| `get_partitions` | `connection, table, schema?` |

For Iceberg, `schema` is the catalog namespace. No tool accepts SQL.

## Install

```bash
pip install ./dlt_db_schema_mcp
# MSSQL also needs the OS package msodbcsql18
```

## Configure

See `secrets.toml.example`. A connection is any section under `[destination]`
or `[sources]` that has `credentials` or `iceberg_catalog`. dlt ignores
`iceberg_catalog`; only this server reads it.

The server reads `$DLT_PROJECT_DIR/.dlt/secrets.toml`. If `DLT_PROJECT_DIR` is
not set, it uses the current directory. dlt environment-variable overrides are
not applied.

## Register with Claude Code

```bash
claude mcp add dlt-db-schema --env DLT_PROJECT_DIR=/path/to/dlt/project -- dlt-db-schema-mcp
```

## Notes

- Use read-only database users. On Oracle, `SELECT` grants (or
  `SELECT_CATALOG_ROLE`) are enough. On MSSQL, grant `VIEW DEFINITION`.
- Oracle partition lookup upper-cases names, so mixed-case quoted names won't
  match.
- JDBC Iceberg catalog: `name` must equal the Java-side catalog name, `uri` is a
  SQLAlchemy URL, and `init_catalog_tables = "false"` stops pyiceberg from
  creating catalog tables. If the catalog uses `jdbc.schema-version=V1`,
  Iceberg views may appear in `list_tables` and fail in `describe_table`.
