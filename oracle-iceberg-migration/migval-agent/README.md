# migval-agent

An LLM agent that prepares and runs [migval](../migval/README.md) validations:

1. It discovers the Oracle tables and their Iceberg copies through an **HTTP MCP server** with
   database metadata tools.
2. It writes one migval config per table to `config/tables.d/<table>.yaml`.
3. It runs migval **after you approve** the config changes, and summarises the report.

It talks to any **OpenAI-compatible** chat completions endpoint that supports tool calling, using the
`openai` SDK. It connects to MCP with the `mcp` SDK (2.x). Everything runs with `python -m`, with no
generated executables.

## Install

```bash
cd migval-agent
uv venv --python /usr/bin/python3 && uv sync        # also installs ../migval (editable)
# or: python3 -m venv .venv && .venv/bin/python -m pip install -e ../migval -e ".[dev]"
```

## Configure

```bash
export OPENAI_BASE_URL=https://llm.internal/v1  OPENAI_API_KEY=...  MIGVAL_AGENT_MODEL=<model>
export MCP_URL=https://mcp.internal/mcp  MCP_TOKEN=...          # MCP_TOKEN optional (Bearer)
export ORACLE_PASSWORD=...  STARROCKS_PASSWORD=...               # for migval itself only

# once: connections, settings and defaults (written only if missing)
uv run python -m migval_agent init --oracle-dsn ora:1521/PDB --oracle-user MIGVAL \
    --starrocks-host starrocks-fe --starrocks-user migval --catalog iceberg_catalog

uv run python -m migval_agent check          # MCP reachable? does the model call tools?
```

## Run

```bash
uv run python -m migval_agent run "validate all tables of owner SALES against iceberg db sales"
```

The agent works in `config/` next to where you run it:

```
config/migval.yaml           connections (${ENV} passwords), settings, defaults, include: tables.d/*.yaml
config/tables.d/orders.yaml  one generated file per table
reports/<run>/               migval reports
logs/agent_<run>.jsonl       full transcript of the agent session (local only)
```

Before migval runs, you see the diff of every config file changed in this session and the exact
command. Answer `y` to run it. Any other text goes back to the agent as feedback, e.g. "use
row_compare: full for countries". `--yes` skips the question (for CI). In that mode, `ask_user`
questions get "no human available".

Options: `--mcp-tools 'oracle_*,iceberg_*'` (glob allowlist of MCP tools offered to the model),
`--send-values`, `--max-turns 60`, `--run-timeout SECONDS`, `--config-dir`, `--temperature`, `-v`.

## What the agent may and may not do

| | |
|---|---|
| Reads | Only through the MCP tools you allow, plus its own config files and the last migval report |
| Writes | Only `config/tables.d/<name>.yaml` (name `[a-z][a-z0-9_]*`), validated with migval's own config parser. Invalid files are not written. |
| Never changes | `accepted_types`, `scn` and `snapshot_id`: these stay human decisions and are carried over when the agent rewrites a file. Files without the generated header (hand-written) are not overwritten. Connections and passwords are not table keys, so they are rejected. |
| Runs | Only `python -m migval.cli run -c config/migval.yaml -t <configured tables> [--checks <known checks>]`, after your approval. No shell. |
| Sends to the model | MCP metadata results, tool results, and a summary of the report (status and message per check). Row values from `row_diff` samples are **redacted** unless you pass `--send-values`. Passwords and the MCP token never go to the model. |

## Notes

- **MCP tools:** the agent uses whatever tools the server lists, so their names and descriptions
  matter. Restrict them with `--mcp-tools` if the server also offers write or admin tools.
- **Tool calling:** the model must support OpenAI-style tool calling; `check` tests it. Smaller
  models may need `--temperature 0`.
- **Many tables:** the transcript grows with every table. Run one owner or table group at a time.
  Re-runs update the existing files, so you can continue later.
- **What stays with you:** the agent cannot know the SCN or snapshot your load used. Set `scn`/
  `snapshot_id` in the table files yourself (see the migval README).
- **Compiled dependencies:** `pydantic-core` (pulled in by `openai` and `mcp`) ships a compiled
  extension module, like `oracledb`. It is loaded by Python, not executed, but it needs a filesystem
  without `noexec`.

## Tests

```bash
uv run pytest      # no network: in-process MCP server, scripted model, fake migval runner
```
