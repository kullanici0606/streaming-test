"""Command line: ``python -m migval_agent init|check|run``."""
from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import logging
import os
import sys
from pathlib import Path

import yaml

ENV_HELP = """environment:
  OPENAI_BASE_URL, OPENAI_API_KEY   OpenAI-compatible endpoint (must support tool calling)
  MIGVAL_AGENT_MODEL                model name on that endpoint
  MCP_URL, MCP_TOKEN (optional)     HTTP MCP server with the database metadata tools
  ORACLE_PASSWORD, STARROCKS_PASSWORD  used by migval itself (never sent to the model)
"""


def _env(name: str) -> str:
    v = os.environ.get(name)
    if not v:
        sys.exit(f"environment variable {name} is not set\n\n{ENV_HELP}")
    return v


def _describe(exc: BaseException) -> str:
    """Unwrap the TaskGroup ExceptionGroups that anyio/mcp raise, to show the actual cause."""
    while isinstance(exc, BaseExceptionGroup) and len(exc.exceptions) == 1:
        exc = exc.exceptions[0]
    return f"{type(exc).__name__}: {exc}"


def cmd_init(a) -> int:
    cfg_dir = Path(a.config_dir)
    main = cfg_dir / "migval.yaml"
    if main.exists():
        print(f"{main} already exists, not touching it")
        return 0
    cfg = {
        "connections": {
            "oracle": {"dsn": a.oracle_dsn, "user": a.oracle_user, "password": "${ORACLE_PASSWORD}"},
            "starrocks": {"host": a.starrocks_host, "port": a.starrocks_port, "user": a.starrocks_user,
                          "password": "${STARROCKS_PASSWORD}", "catalog": a.catalog},
        },
        "settings": {"output_dir": "reports"},
        "defaults": {"use_flashback": True, "row_compare": "bucketed"},
        "include": ["tables.d/*.yaml"],
    }
    (cfg_dir / "tables.d").mkdir(parents=True, exist_ok=True)
    main.write_text("# migval connections, settings and defaults. One file per table in tables.d/.\n"
                    + yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    print(f"wrote {main}")
    return 0


def _openai_client():
    from openai import AsyncOpenAI
    return AsyncOpenAI(base_url=_env("OPENAI_BASE_URL"), api_key=_env("OPENAI_API_KEY"))


async def _check(a) -> int:
    from .mcp_tools import MCPTools
    rc = 0
    try:
        async with MCPTools.connect(_env("MCP_URL"), os.environ.get("MCP_TOKEN"), allow=a.mcp_tools) as tools:
            print(f"MCP: OK, {len(tools.specs)} tools: {', '.join(s['function']['name'] for s in tools.specs)}")
    except Exception as exc:
        print(f"MCP: FAILED ({_describe(exc)})")
        rc = 1
    try:
        client = _openai_client()
        ping = {"type": "function", "function": {"name": "ping", "description": "Reply to a ping.",
                                                 "parameters": {"type": "object", "properties": {}}}}
        resp = await client.chat.completions.create(
            model=_env("MIGVAL_AGENT_MODEL"), tools=[ping], tool_choice="auto",
            messages=[{"role": "user", "content": "Call the ping tool."}])
        calls = resp.choices[0].message.tool_calls or []
        if any(c.function.name == "ping" for c in calls):
            print("model: OK, tool calling works")
        else:
            print("model: reachable, but it did not call the tool; the agent needs tool calling")
            rc = 1
    except Exception as exc:
        print(f"model: FAILED ({_describe(exc)})")
        rc = 1
    return rc


def _approve_interactive(prompt: str) -> str:
    print("\n" + "=" * 78)
    return input(prompt)


def _ask_interactive(question: str) -> str:
    print("\n" + "-" * 78)
    return input(f"agent asks: {question}\n> ")


async def _run(a) -> int:
    from .agent import Agent
    from .local_tools import Workspace
    from .mcp_tools import MCPTools
    from .prompts import system_prompt

    cfg_dir = Path(a.config_dir)
    if not (cfg_dir / "migval.yaml").exists():
        sys.exit(f"{cfg_dir / 'migval.yaml'} is missing: run `python -m migval_agent init ...` first")
    if a.yes:
        approve = lambda prompt: (print(prompt + "y (--yes)"), "y")[1]                     # noqa: E731
        ask = lambda q: "No human is available (--yes). Choose the safest option and report it."  # noqa: E731
    else:
        approve, ask = _approve_interactive, _ask_interactive
    ws = Workspace(str(cfg_dir), approve, ask, send_values=a.send_values, run_timeout=a.run_timeout)
    log_path = ws.project_dir / "logs" / f"agent_{dt.datetime.now():%Y%m%d_%H%M%S}.jsonl"
    async with MCPTools.connect(_env("MCP_URL"), os.environ.get("MCP_TOKEN"), allow=a.mcp_tools) as tools:
        agent = Agent(_openai_client(), _env("MIGVAL_AGENT_MODEL"), system_prompt(), ws.tools(), tools,
                      max_turns=a.max_turns, log_path=log_path, temperature=a.temperature)
        answer = await agent.run(a.task)
    print("\n" + "=" * 78 + "\n" + answer)
    print(f"\n(transcript: {log_path})")
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="migval_agent", description="Discover tables over MCP, write migval "
                                "configs, run migval.", epilog=ENV_HELP,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="cmd", required=True)

    i = sub.add_parser("init", help="write config/migval.yaml (connections, defaults) if it is missing")
    i.add_argument("--config-dir", default="config")
    i.add_argument("--oracle-dsn", required=True)
    i.add_argument("--oracle-user", required=True)
    i.add_argument("--starrocks-host", required=True)
    i.add_argument("--starrocks-port", type=int, default=9030)
    i.add_argument("--starrocks-user", required=True)
    i.add_argument("--catalog", required=True, help="StarRocks external catalog of the Iceberg tables")

    for name, hlp in (("check", "test the MCP connection and the model's tool calling"),
                      ("run", "run the agent on a task")):
        s = sub.add_parser(name, help=hlp)
        s.add_argument("--mcp-tools", default="*", type=lambda v: [x.strip() for x in v.split(",") if x.strip()],
                       help="comma-separated glob allowlist of MCP tool names (default: all)")
        if name == "run":
            s.add_argument("task", help='e.g. "validate all tables of owner SALES against iceberg db sales"')
            s.add_argument("--config-dir", default="config")
            s.add_argument("--yes", action="store_true", help="approve the migval run without asking (CI)")
            s.add_argument("--send-values", action="store_true",
                           help="let the model see row_diff sample values (redacted by default)")
            s.add_argument("--max-turns", type=int, default=60)
            s.add_argument("--run-timeout", type=float, default=None, help="seconds for the migval run")
            s.add_argument("--temperature", type=float, default=None)

    a = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO if a.verbose else logging.WARNING,
                        format="%(asctime)s %(levelname)s %(message)s")
    if a.cmd == "init":
        return cmd_init(a)
    if a.cmd == "check":
        return asyncio.run(_check(a))
    return asyncio.run(_run(a))
