"""The agent loop end to end: scripted model + in-process MCP server + real workspace + fake migval."""
import asyncio
import json
from types import SimpleNamespace

import yaml

from conftest import FakeRunner
from fake_mcp import make_server
from migval_agent.agent import Agent
from migval_agent.mcp_tools import MCPTools
from migval_agent.prompts import system_prompt


def call(id_, name, args):
    return SimpleNamespace(id=id_, type="function",
                           function=SimpleNamespace(name=name, arguments=args if isinstance(args, str) else json.dumps(args)))


class ScriptedModel:
    """Fake AsyncOpenAI: each step is a list of tool calls or a final text; records what it was sent."""

    def __init__(self, steps):
        self.steps, self.requests = list(steps), []
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self.create))

    async def create(self, **kw):
        self.requests.append(json.loads(json.dumps(kw["messages"])))
        self.tools = [t["function"]["name"] for t in kw["tools"]]
        step = self.steps.pop(0)
        msg = (SimpleNamespace(content=step, tool_calls=None) if isinstance(step, str)
               else SimpleNamespace(content=None, tool_calls=step))
        return SimpleNamespace(choices=[SimpleNamespace(message=msg)])


ORDERS = {"name": "orders", "source": "SALES.ORDERS", "target": "sales.orders", "primary_key": ["ORDER_ID"],
          "partition": {"column": "ORDER_DATE", "granularity": "month"}}
COUNTRIES = {"name": "countries", "source": "SALES.COUNTRIES", "target": "sales.countries",
             "primary_key": ["CODE"], "row_compare": "full"}


def tool_results(model, request_index):
    """Tool results the model received in this request that it had not seen in the previous one."""
    seen = len(model.requests[request_index - 1]) if request_index else 0
    return [m["content"] for m in model.requests[request_index][seen:] if m["role"] == "tool"]


def run_agent(make_ws, steps, answers=("y",), tmp_path=None):
    model = ScriptedModel(steps)
    ws = make_ws(answers=answers)

    async def go():
        async with MCPTools.connect(make_server(), allow=["oracle_*", "iceberg_*"]) as tools:
            agent = Agent(model, "test-model", system_prompt(), ws.tools(), tools, max_turns=10,
                          log_path=ws.project_dir / "logs" / "t.jsonl")
            return await agent.run("validate owner SALES against iceberg db sales")
    return asyncio.run(go()), model, ws


def test_discover_write_validate_run(make_ws, config_dir):
    steps = [
        [call("1", "list_table_configs", {}), call("2", "mcp_oracle_list_tables", {"owner": "SALES"}),
         call("3", "mcp_iceberg_list_tables", {"database": "sales"})],
        [call("4", "mcp_oracle_describe_table", {"table": "SALES.ORDERS"}),
         call("5", "mcp_iceberg_describe_table", {"table": "sales.orders"})],
        [call("6", "write_table_config", {"table": ORDERS}), call("7", "write_table_config", {"table": COUNTRIES})],
        [call("8", "validate_config", {})],
        [call("9", "run_migval", {"tables": ["orders", "countries"]})],
        [call("10", "read_report", {"table": "orders", "check": "row_diff"})],
        "orders: FAIL (row_diff: 1 changed row in AMOUNT). countries: not in this report.",
    ]
    answer, model, ws = run_agent(make_ws, steps)
    assert answer.startswith("orders: FAIL")
    assert "mcp_admin_drop_table" not in model.tools and "write_table_config" in model.tools

    # the model saw the real MCP results and the tool outcomes
    disc = tool_results(model, 1)
    assert json.loads(disc[1])[0] == {"table": "SALES.ORDERS", "num_rows": 20000000}
    assert json.loads(tool_results(model, 2)[1])["partition"] == ["month(order_date)"]
    assert all(json.loads(r)["ok"] for r in tool_results(model, 3))
    validated = json.loads(tool_results(model, 4)[-1])
    assert [t["name"] for t in validated["result"]] == ["countries", "orders"]
    run = json.loads(tool_results(model, 5)[-1])
    assert run["ok"] and run["result"]["exit_code"] == 1
    assert "redacted" in json.loads(tool_results(model, 6)[-1])["result"]["details"]

    # files on disk, approval asked exactly once, transcript written locally
    assert yaml.safe_load((config_dir / "tables.d" / "countries.yaml").read_text())["row_compare"] == "full"
    assert len(ws.prompts) == 1 and "tables.d/orders.yaml" in ws.prompts[0]
    assert (ws.project_dir / "logs" / "t.jsonl").exists()


def test_declined_run_returns_feedback_to_the_model(make_ws):
    steps = [
        [call("1", "write_table_config", {"table": ORDERS})],
        [call("2", "run_migval", {"tables": ["orders"]})],
        "The user declined; waiting for instructions.",
    ]
    answer, model, ws = run_agent(make_ws, steps, answers=["add row_compare: full first"])
    result = json.loads(tool_results(model, 2)[-1])
    assert not result["ok"] and result["user_feedback"] == "add row_compare: full first"


def test_bad_arguments_and_unknown_tools_are_reported(make_ws):
    steps = [
        [call("1", "write_table_config", "{not json"), call("2", "no_such_tool", {}),
         call("3", "mcp_oracle_describe_table", {"table": "SALES.NOPE"})],
        "done",
    ]
    answer, model, ws = run_agent(make_ws, steps)
    bad_json, unknown, mcp_err = tool_results(model, 1)
    assert "invalid JSON arguments" in bad_json
    assert "unknown tool" in unknown
    assert mcp_err.startswith("ERROR:")


def test_max_turns(make_ws):
    steps = [[call(str(i), "list_table_configs", {})] for i in range(10)]
    answer, model, ws = run_agent(make_ws, steps)
    assert answer.startswith("Stopped after 10 turns")


def test_system_prompt_includes_migval_reference():
    p = system_prompt()
    assert "## Configuration reference (per table)" in p and "accepted_types" in p and "| `number_fit` |" in p
