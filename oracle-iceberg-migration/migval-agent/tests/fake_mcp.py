"""In-process MCP server with metadata tools shaped like a typical database metadata server."""
import logging

from mcp.server.mcpserver import MCPServer

logging.getLogger("mcp").setLevel(logging.CRITICAL)

ORACLE = {
    "SALES.ORDERS": {"num_rows": 20_000_000, "primary_key": ["ORDER_ID"],
                     "columns": [{"name": "ORDER_ID", "type": "NUMBER(12,0)"},
                                 {"name": "ORDER_DATE", "type": "DATE"},
                                 {"name": "AMOUNT", "type": "NUMBER(12,2)"}]},
    "SALES.COUNTRIES": {"num_rows": 250, "primary_key": ["CODE"],
                        "columns": [{"name": "CODE", "type": "CHAR(2)"}, {"name": "NAME", "type": "VARCHAR2(80)"}]},
}
ICEBERG = {
    "sales.orders": {"partition": ["month(order_date)"],
                     "columns": [{"name": "order_id", "type": "bigint"}, {"name": "order_date", "type": "datetime"},
                                 {"name": "amount", "type": "decimal(12,2)"}]},
    "sales.countries": {"partition": [],
                        "columns": [{"name": "code", "type": "varchar"}, {"name": "name", "type": "varchar"}]},
}


def make_server() -> MCPServer:
    srv = MCPServer("fake-db-metadata", log_level="CRITICAL")

    @srv.tool(description="List Oracle tables of an owner with their row counts")
    def oracle_list_tables(owner: str) -> list[dict]:
        return [{"table": k, "num_rows": v["num_rows"]} for k, v in ORACLE.items() if k.startswith(owner + ".")]

    @srv.tool(description="Columns and primary key of an Oracle table (OWNER.TABLE)")
    def oracle_describe_table(table: str) -> dict:
        if table not in ORACLE:
            raise ValueError(f"no such table {table}")
        return ORACLE[table]

    @srv.tool(description="List Iceberg tables of a database")
    def iceberg_list_tables(database: str) -> list[str]:
        return [k for k in ICEBERG if k.startswith(database + ".")]

    @srv.tool(description="Columns and partition spec of an Iceberg table (db.table)")
    def iceberg_describe_table(table: str) -> dict:
        return ICEBERG[table]

    @srv.tool(description="Drop a table (must never be offered to the agent)")
    def admin_drop_table(table: str) -> str:
        return "dropped"

    return srv
