import asyncio
import json

from fake_mcp import make_server
from migval_agent.mcp_tools import MCPTools

ALLOW = ["oracle_*", "iceberg_*"]


def run(coro):
    return asyncio.run(coro)


def test_tools_are_listed_and_filtered():
    async def go():
        async with MCPTools.connect(make_server(), allow=ALLOW) as tools:
            return tools.specs
    specs = run(go())
    names = [s["function"]["name"] for s in specs]
    assert names == ["mcp_oracle_list_tables", "mcp_oracle_describe_table", "mcp_iceberg_list_tables",
                     "mcp_iceberg_describe_table"]          # admin_drop_table is not offered
    params = specs[0]["function"]["parameters"]
    assert params["required"] == ["owner"] and params["properties"]["owner"]["type"] == "string"
    assert specs[0]["function"]["description"].startswith("List Oracle tables")


def test_call_results_errors_and_truncation():
    async def go():
        async with MCPTools.connect(make_server(), allow=ALLOW, result_limit=60) as tools:
            ok = await tools.call("mcp_oracle_list_tables", {"owner": "SALES"})
            err = await tools.call("mcp_oracle_describe_table", {"table": "SALES.NOPE"})
            return ok, err, tools.handles("mcp_admin_drop_table")
    ok, err, drop = run(go())
    assert ok.startswith('[{"table": "SALES.ORDERS", "num_rows": 20000000}') and "truncated at 60" in ok
    assert err.startswith("ERROR:")
    assert drop is False


def test_full_result_is_json():
    async def go():
        async with MCPTools.connect(make_server(), allow=ALLOW) as tools:
            return await tools.call("mcp_iceberg_describe_table", {"table": "sales.orders"})
    assert json.loads(run(go()))["partition"] == ["month(order_date)"]
