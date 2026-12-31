# Moving migval-agent to fully autonomous operation

Status: **proposal, nothing implemented yet.** This document lists what has to change so that the
agent can run without a human (cron or Airflow): discover the tables, write the configs, run migval
and publish the result.

## 1. Where the agent depends on a human today

| Today | Where in the code | Why it blocks autonomy |
|---|---|---|
| Approval before every migval run | `Workspace.run_migval` calls `approve()`; `cli._approve_interactive` reads the terminal | No one answers in cron |
| `ask_user` for ambiguous decisions | `Workspace.ask_user`, `cli._ask_interactive` | With `--yes` the model is told to "choose the safest option", so it **guesses** |
| `scn` / `snapshot_id` are human-only | `HUMAN_KEYS` in `local_tools.py` | Without them every run reads the *current* SCN/snapshot and reports a snapshot WARN, so the result is not tied to a specific load |
| `accepted_types` is human-only | `HUMAN_KEYS` | **Must stay human-only**: an unattended agent must never approve its own deviations |
| The result is only text on stdout | `cli._run` prints the answer and always returns 0 | A scheduler cannot tell PASS from FAIL from "agent failed" |
| One long conversation for all tables | `Agent.run` | The context grows with each table; one bad table can derail the whole run |

`--yes` exists, but it is **not** autonomous mode. It approves everything and lets the model guess.
Do not schedule it.

## 2. Target design

```
scheduler ─► python -m migval_agent auto --policy policy.yaml --manifest load_manifest.yaml
              │
              ├─ 1. table list   (deterministic: MCP list tool, or --tables / manifest)
              ├─ 2. per table, a fresh short agent session:
              │       discover → write config → POLICY check (replaces the human)
              │       └─ needs a human? → record it in the decision queue, skip the table, no guessing
              ├─ 3. migval run for all tables that passed the policy (one run)
              └─ 4. summary.json + exit code   (+ optional notification hook)
```

Principles:

- **A rule file replaces the human approval.** Code applies `policy.yaml` to the config diff. The
  model never decides whether its own change is allowed.
- **Defer, don't guess.** Anything the policy can't decide goes to `decisions/pending.yaml`. A human
  handles it later in interactive mode, and the next autonomous run picks it up.
- **Facts come from the pipeline, not the model.** `scn` and `snapshot_id` come from a load
  manifest. `accepted_types` only ever comes from humans.

## 3. Rollout in stages

| Stage | What runs unattended | Config changes |
|---|---|---|
| **A. Scheduled validation** | `migval run` on existing, already approved configs. No LLM at all. | None |
| **B. Autonomous, review by PR** | The agent writes new or changed configs to a branch | A human merges them. Only merged configs are run (stage A). |
| **C. Fully autonomous** | Agent + policy + run | Allowed by the policy; everything else goes to the decision queue |

Stage A is possible today: see "Automation" in the migval README. Go to C only after B has run
cleanly for a while. Pushing branches or opening PRs, and sending notifications, publish data outside
this machine: that needs an explicit team decision about where it goes.

## 4. Changes per file

### `src/migval_agent/policy.py` (new)

Loads `policy.yaml` and evaluates one table's proposed config against the existing file. It returns
`allow` / `defer(reason)`. Proposed rules:

```yaml
# policy.yaml
max_tables_per_run: 50
allowed_keys: [name, source, target, primary_key, column_map, partition, bucket, row_compare, checks]
defer_when:
  new_table: false                 # true = every new table needs a human the first time
  changed_keys: [source, target, primary_key]     # changing these on an existing file needs a human
  adds_exclude_columns: true       # exclusions need reviewer approval (guidelines §7)
  no_primary_key: true
row_compare_full_max_rows: 2000000 # refuse 'full' above this (row count from the MCP metadata)
allowed_checks: all                # or a list
run_window: "01:00-05:00"          # optional: protect Oracle during business hours
```

### `src/migval_agent/local_tools.py`

- **`Workspace.__init__`:** accept `policy`, `manifest` and `decisions_path` instead of only `approve`.
- **`write_table_config`:**
  - after validation, call `policy.evaluate(old, new)`;
  - on `defer`: don't write, append to the decision queue, and return
    `{"ok": false, "deferred": reason}` so the model moves on;
  - set `scn` / `snapshot_id` from the manifest (code, not model input). Keep `HUMAN_KEYS` for model
    input unchanged.
- **`ask_user`:** in autonomous mode, append the question to `decisions/pending.yaml` with the table
  name, and return "deferred: skip this table". Never return a guess.
- **`run_migval`:** in autonomous mode, replace `approve()` with the policy checks (run window, max
  tables, allowed checks). Save the session diff to `reports/<run>/config.diff` for the audit trail.
- Add `self.outcomes`: per table `configured | deferred | failed`, used for the summary.

### `src/migval_agent/manifest.py` (new)

Reads the load manifest, written by the load pipeline (Airflow task, load log table export):

```yaml
sales.orders:    {scn: 123456789012, snapshot_id: 8744736658442914487}
sales.countries: {scn: 123456789012, snapshot_id: 1234}
```

A table without a manifest entry is deferred, or validated with a WARN, depending on the policy key
`require_manifest: true|false`. The alternative is an MCP tool that returns the current Iceberg
snapshot. The manifest is better because it holds the snapshot *the load produced*.

### `src/migval_agent/agent.py`

- Retry transient endpoint errors with backoff: `AsyncOpenAI(max_retries=…)`, plus handling of
  `APIConnectionError` / `RateLimitError`.
- Add a token/turn budget **per table**: `max_turns` per session (e.g. 15).
- Handle `finish_reason == "length"` and an empty response: end the session as `failed` instead of
  looping.

### `src/migval_agent/batch.py` (new)

This is the outer loop, in plain Python:

1. Get the table list: from `--tables`, from the manifest, or from one MCP listing call. If the MCP
   list tool has a fixed name, call it directly from code.
2. For each table, start a fresh `Agent` with a short task ("configure `SALES.ORDERS` → `sales.orders`")
   and the autonomous prompt.
3. Collect `Workspace.outcomes`. Run migval **once** for all configured tables, through the same
   subprocess path as `run_migval`.
4. Write `reports/<run>/summary.json`: tables, statuses, deferred decisions, the migval exit code, and
   the transcript paths.

### `src/migval_agent/prompts.py`

Add `AUTONOMOUS` workflow text: one table per session, never ask, call `write_table_config` exactly
once, and stop after a deferral. Steps 5–6 (run, summarise) move to `batch.py`, so the model doesn't
run migval in this mode.

### `src/migval_agent/cli.py`

New subcommand:

```
python -m migval_agent auto --policy policy.yaml [--manifest m.yaml] [--tables a,b] [--mcp-tools ...]
```

- **Lock file:** `config/.agent.lock`, so two scheduled runs don't overlap.
- **Exit codes:** `0` all PASS/WARN · `1` migval FAIL/ERROR · `2` agent or config error ·
  `3` nothing failed but decisions are pending (a human is needed).
- Remove `--yes` from `run`, or at least print a warning that it is not meant for scheduling.
- Optional `--notify-cmd` hook that receives `summary.json`. What it calls (mail, chat) is a team
  decision.

### `tests/`

- `test_policy.py`: every rule; a changed `source` or `primary_key` and a new `exclude_columns` are
  deferred; `full` above the row limit is refused.
- `test_autonomous.py`, with a scripted model:
  - `ask_user` → deferred, and the table is skipped;
  - the manifest fills `scn` / `snapshot_id`;
  - the model can't set `accepted_types` even in autonomous mode;
  - exit codes `0/1/2/3`;
  - the lock file prevents a second run;
  - `summary.json` content.
- `test_batch.py`: one session per table, and a failing table doesn't stop the others.

### Docs and deployment

- `README.md` / `docs/USER_GUIDE.md`: describe `auto`, `policy.yaml`, the decision queue, and how a
  human clears it (`run` in interactive mode on the deferred tables).
- **Scheduler examples:** an Airflow task after the load. It writes the manifest from XCom, runs
  `python -m migval_agent auto …`, and branches on exit codes 1/3. Or a cron line with the lock.
- **Service account:** a dedicated MCP token and DB users (read-only + `FLASHBACK`), with secrets from
  the secret store rather than a shell profile.
- **Retention:** keep `reports/`, `logs/` and the `config.diff` files for the audit period.

## 5. Risks to accept explicitly

- **Wrong pairing or key with no human looking.** Mitigations: `defer_when` rules, `new_table: true`
  for the first weeks, and stage B (PR review) before stage C.
- **Load on Oracle.** Full scans run unattended. Mitigations: `run_window`, `oracle_hint`, and
  `row_compare_full_max_rows`.
- **Model changes.** Pin the model version on the endpoint, use `temperature: 0`, and re-run the
  tests and a known sample of tables after every model change.
- **Data sent to the LLM endpoint.** Same as interactive mode: metadata and summaries, but now
  unattended and on a schedule. Make sure that is covered by the endpoint's data agreement.

## 6. Definition of done for autonomous mode

- [ ] All tests above pass. The existing interactive tests still pass.
- [ ] Two weeks of stage B with no wrong pairing or key merged.
- [ ] A pilot of stage C on one schema: every deferred decision was correct to defer, and no config
      was changed outside the policy.
- [ ] Exit codes are wired into the scheduler, the lock is tested, and the retention is set.
