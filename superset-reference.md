# Superset MCP reference

Read on demand; CLAUDE.md points here. Live tool schemas, `get_chart_type_schema` and
the `chart://configs` resource always win over this file.
Verified against Apache Superset master (`superset/mcp_service`), 2026-09.

## 1. Concepts

| Concept | Definition |
|---|---|
| **Database** | Connection to a SQL engine. Its `database_id` is needed by `execute_sql`. |
| **Dataset** | What charts query. **Physical** = one table/view. **Virtual** = saved SQL, wrapped as a subquery in every chart query. |
| **Column** | Dataset field. `is_dttm` marks temporal columns; `main_dttm_col` is the default time column. |
| **Metric** | Aggregate expression. **Saved**: `{"name": "revenue", "saved_metric": true}` (no aggregate). **Ad-hoc**: `{"name": "amount", "aggregate": "SUM"}`, or `sql_expression` + `label`. |
| **Semantic layer** | Curated metrics/dimensions of datasets or external semantic views (`list_metrics`, `get_table`, `query_dataset`). |
| **Chart (slice)** | Saved visualization: dataset + `viz_type` + settings (`form_data`). |
| **chart_type / kind** | MCP config discriminator: `xy`, `table`, `big_number`, `pie`, `pivot_table`, `mixed_timeseries`, `gauge`, `treemap_v2`, `histogram`, `box_plot`, `waterfall`, `handlebars` (+ host-gated `interactive_pivot`). `kind` = `line`/`bar`/`area`/`scatter` within `xy`. |
| **Explore link** | Unsaved chart state (`form_data_key`) a human can refine and save. |
| **Dashboard** | Charts, markdown, headers, rows, tabs on a 12-column grid (`position_json`) + `json_metadata` (colors, cross-filters, refresh). |
| **Native filter** | Dashboard filter (`filter_select`, `filter_time`) applied to charts in its scope. |
| **Cross-filter** | Clicking a data point filters other charts (`cross_filters_enabled`). |
| **Time range / grain** | Range: `"Last 90 days"`, `"2025-01-01 : 2025-06-30"`, `"No filter"`. Grain: `PT1H`, `P1D`, `P1W`, `P1M`, `P3M`, `P1Y`. |
| **Row / series limit** | Max rows returned / max distinct `group_by` series (top N). |
| **Query mode** | Tables: `aggregate` (GROUP BY + metrics) or `raw` (row-level). |
| **RBAC / RLS** | Roles (Admin; Alpha creates; Gamma/Viewer read-only) and row-level security. MCP enforces both as the UI does. |
| **Cache** | Per-query result cache (`cache_timeout`); per call `use_cache` / `force_refresh`. |
| **Soft delete** | With `SOFT_DELETE` flag, deleted charts/dashboards go to trash (`restore_*`). |

## 2. Tool map

**W** = needs write access · **⚠** = destructive or access-changing (confirm first).

- **System:** `health_check` (no args) · `get_instance_info` (stats, current user/roles) · `get_schema` (filterable/sortable list columns) · `find_users` (name → id, for filtering only) · `generate_bug_report`
- **Datasets / semantic layer:** `list_datasets` · `get_dataset_info` · `query_dataset` · `list_metrics` · `get_table` · `get_compatible_dimensions` · `get_compatible_metrics` · `create_dataset` W · `create_virtual_dataset` W · `update_dataset_metric` W⚠
- **Charts:** `list_charts` · `get_chart_info` · `get_chart_data` (json/csv/excel) · `get_chart_sql` · `get_chart_preview` · `get_chart_type_schema` · `generate_explore_link` · `generate_chart` W · `update_chart` W · `update_chart_preview` W · `delete_chart` W⚠ · `restore_chart` W
- **Dashboards:** `list_dashboards` · `get_dashboard_info` · `get_dashboard_layout` · `get_dashboard_datasets` · `generate_dashboard` W · `update_dashboard` W · `duplicate_dashboard` W · `add_chart_to_existing_dashboard` W · `remove_chart_from_dashboard` W⚠ · `manage_native_filters` W · `manage_dashboard_owners` W⚠ · `manage_dashboard_roles` W⚠ · `manage_dashboard_certification` W⚠ · `delete_dashboard` W⚠ · `restore_dashboard` W
- **SQL:** `list_databases` · `get_database_info` · `execute_sql` (SQL Lab permission) · `save_sql_query` W · `open_sql_lab_with_context` · `list_saved_queries` · `get_saved_query_info` · `list_queries` · `get_query_info`
- **Other:** `list_themes` · `get_theme_info` · `create_theme` W · `list_tags` · `get_tag_info` · `list_reports` · `get_report_info` · annotation layers (`list_annotation_layers`, `get_annotation_layer_info`, `list_layer_annotations`, `get_layer_annotation_info`) · admin-only `list_rls_filters`, `get_rls_filter_info`, `list_users`, `get_user_info`, `list_roles`, `get_role_info` · `list_tasks`, `get_task_info`
- **Resources / prompts:** `chart://configs`, `instance://metadata`, `superset://schema/{chart,dataset,dashboard,all}`; prompts `quickstart`, `create_chart_guided`.

## 3. Config shape (illustrative)

MCP names, not `form_data` keys (`group_by`, `filters` — not `groupby`, `adhoc_filters`):

```jsonc
{"chart_type": "xy", "kind": "line",
 "x": {"name": "order_date"}, "time_grain": "P1W",
 "y": [{"name": "revenue", "saved_metric": true}],
 "group_by": [{"name": "region"}], "series_limit": 8,
 "filters": [{"column": "status", "op": "IN", "value": ["paid", "shipped"]}],
 "y_axis": {"format": "$,.0f", "title": "Revenue"}}
```

- Aggregates: `SUM COUNT AVG MIN MAX COUNT_DISTINCT MEDIAN PERCENTILE STDDEV_SAMP VAR_SAMP`.
- Filter ops: `= != > < >= <= LIKE ILIKE NOT LIKE IN NOT IN IS NULL IS NOT NULL` (`IN` takes a list; `IS NULL` no value).
- Labels must be unique across `x`, `y`, `group_by`. Dataset IDs are numeric or UUID, never `schema.table`.
- d3 formats: `SMART_NUMBER`, `,.0f`, `$,.2f`, `.1%`.

## 4. Choosing a chart

| Question | Chart |
|---|---|
| Headline number | `big_number` (trendline if trend matters) |
| Change over time | `xy` line; bar for few discrete periods; area only for stacked composition |
| Compare / rank categories | `xy` bar, horizontal for long labels, sorted, top N |
| Part of whole | stacked bar, or `pie` / `treemap_v2` with few slices |
| Two measures, different scales | `mixed_timeseries` |
| Distribution | `histogram` / `box_plot` |
| Cumulative contribution | `waterfall` |
| Cross-tab / exact values | `pivot_table` / `table` |

## 5. Custom layouts

Prefer `generate_dashboard`'s auto-layout. For custom rows, headers or markdown, read an
existing dashboard with `get_dashboard_layout` and copy its `position_json` structure
rather than writing the tree from memory; row widths sum to ≤ 12 grid columns.
`update_dashboard` replaces `position_json` wholesale — only pass a complete tree.

## 6. Errors → fixes

| Symptom | Fix |
|---|---|
| Validation error on `chart_type` | `line`/`bar` are `kind` values under `chart_type: "xy"`. |
| "column not found" on a metric | It's a saved metric: `saved_metric: true`, no `aggregate`. |
| Duplicate label error | Give `y` / `group_by` entries unique `label`s. |
| `update_chart` validation error | Send the complete config, including `chart_type` and required fields. |
| Big Number shows a tiny value | Set `aggregation: "sum"` (default `LAST_VALUE`). |
| Response too large | Lower `page_size` / `row_limit`, add filters, select fewer columns. |
| Permission denied / tool missing | User lacks the role: explain, suggest an admin; don't retry. |
| `add_chart_to_existing_dashboard` → `permission_denied` | Tell the user; create a new dashboard only if they confirm. |
| Slow or timed-out chart | Bound time, coarsen grain, cut cardinality; inspect `get_chart_sql`. |
