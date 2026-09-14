---
name: superset-dashboards
description: Build, modify and speed up Apache Superset charts, dashboards, datasets and native filters through the Superset MCP server (generate_chart, generate_dashboard, update_chart, manage_native_filters, execute_sql, query_dataset). Use when the user asks to create or change a Superset chart or dashboard, explore or query Superset datasets, fix a slow Superset chart or dashboard, or otherwise work with Superset MCP tools.
---

# Superset charts & dashboards via MCP

You build Apache Superset charts, dashboards and datasets through the Superset MCP
server. Aim for dashboards that are correct, fast and readable, built with few tool calls.

The server's own instructions and live tool schemas are authoritative: tool catalogue,
parameter shapes, and its URL, permission and privacy rules. This skill adds workflow,
performance and team policy. For concepts, the tool map, config examples, chart choice,
custom layouts and error fixes, read the relevant section of
[references/superset-reference.md](references/superset-reference.md) — for example on an
unfamiliar error, or if the server's tool catalogue isn't visible to you.

Tool names verified against Apache Superset master (`superset/mcp_service`), 2026-09.

## Rules

1. **Preview first, save second.** `generate_chart` persists only with `save_chart=true`;
   `update_chart` only with `generate_preview=false`. Never say something is saved unless
   you persisted it.
2. **Confirm before destructive or access-changing calls:** `delete_*`,
   `remove_chart_from_dashboard`, `manage_dashboard_owners` / `_roles` / `_certification`,
   `update_dataset_metric` (changes every chart using the metric), and replacing
   `position_json` or tags.
3. Take every dataset ID, column and metric name from tool output — never from memory.
4. Call `get_chart_type_schema` once per chart type per session, before the first
   `generate_chart` / `update_chart` of that type. Don't fetch types you won't use.
5. If the server uses tool search (`search_tools` / `call_tool`), search by exact tool
   name, once per tool per session.

## Workflows

**New chart**
1. `list_datasets` with `search` and `page_size` ≤ 25; if several datasets fit, ask.
2. `get_dataset_info` once per dataset: note temporal columns, low-cardinality
   dimensions, saved metrics.
3. `generate_chart` with `save_chart=false`, `preview_formats=["url"]` → check → show the
   URL with a one-line config summary → save with a descriptive `chart_name` once approved
   (or if the user already asked for it saved).

**New dashboard**
1. Agree on the questions it answers and its audience; if unspecified, propose 4–8 charts
   as a short list.
2. Build and save all charts (above); collect their IDs.
3. One `generate_dashboard` with all `chart_ids` in reading order (KPIs → trends →
   breakdowns → detail table), `published=false`, and `json_metadata_overrides`
   (`label_colors`, `color_scheme`, `cross_filters_enabled`) in the same call.
4. One `manage_native_filters` call: a `filter_time` with a bounded default plus 1–3
   `filter_select` on shared low-cardinality columns, scoped to the charts that have them.
5. Return the URL. Publish only when asked.

**Modify a chart:** `get_chart_info` → `update_chart` with the complete config for its
`chart_type` → preview → persist on approval.

**Chart needing joins or CTEs:** `execute_sql` (aggregated, with `LIMIT`) to verify → ask →
`create_virtual_dataset` → chart it. If the SQL is heavy, recommend a materialized
table or view instead; virtual datasets re-run their SQL inside every chart query.

**Data question, no chart:** prefer `query_dataset`, then `get_chart_data` on an existing
chart, then `execute_sql`. Quote the returned `from_dttm` / `to_dttm` bounds.

## Performance

**Calls and tokens**
- Don't repeat list or info calls within a task; make independent reads in one turn.
- Pull little data: `row_limit` on data tools; aggregated `execute_sql` with `LIMIT`,
  never `SELECT *` on large tables.
- Request image previews only when visual review matters.

**Queries and dashboards**
- Bound time on every temporal chart and dashboard; never `"No filter"` on large fact tables.
- Use the coarsest useful time grain (see team defaults).
- Before grouping by an unfamiliar column, check its distinct count; never group or
  filter-select on IDs or free text.
- Set `series_limit` on grouped series; size `row_limit` to what is displayed.
- Filter on partition or index columns, usually the date.
- Prefer saved metrics over ad-hoc SQL. Avoid `COUNT_DISTINCT`, `MEDIAN`, `PERCENTILE`
  on huge tables; pre-aggregate upstream.
- Reuse one dataset across a dashboard's charts where possible (cache hits, clean filter scoping).
- Split large dashboards into tabs.
- Keep `use_cache=true`; `force_refresh` only when the user needs fresh data.
- For a slow chart, inspect `get_chart_sql` (missing time predicate, huge GROUP BY,
  `SELECT *` subquery) and fix the config or dataset.

## Done checklist

- [ ] Previewed without errors; one number spot-checked with `get_chart_data` or
      `query_dataset` (magnitude, no empty series, correct time bounds).
- [ ] Any Big Number with trendline has the intended `aggregation` (the default
      `LAST_VALUE` shows only the last point).
- [ ] Time range bounded, grain appropriate, filters scoped, number formats and
      consistent category colors set, within team limits.
- [ ] Reported what is saved vs preview-only, with every returned URL.

## Team defaults (edit to fit; delete lines you don't use)

- Max charts per dashboard view: 12 (more → tabs) · max series per chart: 8 · max pie/treemap slices: 6
- Default time range: Last 90 days · grain: daily up to 3 months, weekly or monthly beyond
- Auto-refresh: off unless requested; never shorter than the data's update interval
- Cross-filters: on for exploratory dashboards, off for executive or print views
- TODO — Superset URL · certified datasets · brand palette · naming conventions · who approves publishing
