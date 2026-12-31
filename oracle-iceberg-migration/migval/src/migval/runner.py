"""Orchestrates validation of one or more tables and writes the reports."""
from __future__ import annotations

import datetime as dt
import json
import logging
import os
import time
from typing import Any, Dict, List, Optional

from .checks import CHECKS, ERROR, SKIP, CheckResult, Context, worst
from .config import ALL_CHECKS, Config, TableConfig
from .dialects import ORACLE, STARROCKS
from .normalize import jsonable
from .schema import FAIL, PASS, WARN, fetch_oracle_columns, fetch_starrocks_columns, match_columns

log = logging.getLogger(__name__)


def validate_table(cfg: Config, table: TableConfig, src, tgt, only_checks: Optional[List[str]] = None) -> Dict[str, Any]:
    started = dt.datetime.now(dt.timezone.utc)
    results: List[CheckResult] = []
    checks = [c for c in ALL_CHECKS if c in table.checks and (not only_checks or c in only_checks)]

    scn = table.scn
    if table.use_flashback and scn is None:
        scn = src.current_scn()
        if scn is None:
            results.append(CheckResult("snapshot", WARN,
                                       "could not read current SCN (needs V$DATABASE or DBMS_FLASHBACK); "
                                       "source is NOT pinned - set scn in config"))
    if not table.snapshot_id:
        results.append(CheckResult("snapshot", WARN,
                                   "snapshot_id not set: target is read at its current snapshot"))
    src_ref = ORACLE.table_ref(table.source, scn if table.use_flashback else None)
    tgt_ref = STARROCKS.table_ref(table.target, cfg.starrocks.catalog, table.snapshot_id)
    tgt_base_ref = STARROCKS.table_ref(table.target, cfg.starrocks.catalog, None)

    if cfg.settings.refresh_target_metadata:
        try:
            tgt.query(f"REFRESH EXTERNAL TABLE {tgt_base_ref}")
        except Exception as exc:
            results.append(CheckResult("snapshot", WARN, f"REFRESH EXTERNAL TABLE failed: {exc}"))

    report: Dict[str, Any] = {"name": table.name, "source": table.source, "target": table.target,
                              "source_ref": src_ref, "target_ref": tgt_ref, "scn": scn,
                              "snapshot_id": table.snapshot_id, "started": started.isoformat()}
    try:
        t0 = time.time()
        schema = match_columns(table, fetch_oracle_columns(src, table.source),
                               fetch_starrocks_columns(tgt, tgt_base_ref))
        log.info("[%s] schema loaded in %.1fs: %d column pairs", table.name, time.time() - t0, len(schema.pairs))
    except Exception as exc:
        log.exception("[%s] schema discovery failed", table.name)
        results.append(CheckResult("schema", ERROR, f"schema discovery failed: {type(exc).__name__}: {exc}"))
        return _finish(report, results)

    ctx = Context(table=table, settings=cfg.settings, src=src, tgt=tgt, src_ref=src_ref,
                  tgt_ref=tgt_ref, schema=schema, scn=scn, checks=checks)
    try:
        for name in checks:
            log.info("[%s] running %s", table.name, name)
            t0 = time.time()
            try:
                out = CHECKS[name](ctx)
                for r in out:
                    if not r.seconds:
                        r.seconds = time.time() - t0
            except Exception as exc:
                log.exception("[%s] %s failed", table.name, name)
                out = [CheckResult(name, ERROR, f"{type(exc).__name__}: {exc}", seconds=time.time() - t0)]
            for r in out:
                log.info("[%s] %-20s %-5s %s", table.name, r.check, r.status, r.message)
            results.extend(out)
    finally:
        ctx.close()
    return _finish(report, results)


def _finish(report: Dict[str, Any], results: List[CheckResult]) -> Dict[str, Any]:
    report["finished"] = dt.datetime.now(dt.timezone.utc).isoformat()
    report["status"] = worst(r.status for r in results) if results else SKIP
    report["checks"] = [r.to_dict() for r in results]
    return report


def run(cfg: Config, table_names: Optional[List[str]] = None, only_checks: Optional[List[str]] = None,
        output_dir: Optional[str] = None, connect=None) -> Dict[str, Any]:
    """Validate the selected tables. ``connect`` may be injected for tests: () -> (src, tgt)."""
    tables = [cfg.table(n) for n in table_names] if table_names else cfg.tables
    if connect is None:
        from .connectors import OracleConnector, StarRocksConnector
        connect = lambda: (OracleConnector(cfg.oracle), StarRocksConnector(cfg.starrocks))  # noqa: E731
    src, tgt = connect()
    run_id = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    report: Dict[str, Any] = {"run_id": run_id, "started": dt.datetime.now(dt.timezone.utc).isoformat(),
                              "tables": []}
    try:
        for t in tables:
            report["tables"].append(validate_table(cfg, t, src, tgt, only_checks))
    finally:
        src.close()
        tgt.close()
    report["finished"] = dt.datetime.now(dt.timezone.utc).isoformat()
    report["status"] = worst(t["status"] for t in report["tables"]) if report["tables"] else SKIP
    out_dir = os.path.join(output_dir or cfg.settings.output_dir, run_id)
    write_reports(report, out_dir)
    report["output_dir"] = out_dir
    return report


def exit_code(report: Dict[str, Any], fail_on_warn: bool) -> int:
    bad = {FAIL, ERROR} | ({WARN} if fail_on_warn else set())
    return 1 if any(t["status"] in bad for t in report["tables"]) else 0


_ICON = {PASS: "✅", WARN: "⚠️", FAIL: "❌", ERROR: "💥", SKIP: "⏭️"}


def write_reports(report: Dict[str, Any], out_dir: str) -> None:
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, "report.json"), "w", encoding="utf-8") as fh:
        json.dump(jsonable(report), fh, indent=2, ensure_ascii=False)
    with open(os.path.join(out_dir, "report.md"), "w", encoding="utf-8") as fh:
        fh.write(render_markdown(report))


def render_markdown(report: Dict[str, Any]) -> str:
    lines = [f"# Migration validation report {report['run_id']}", "",
             f"Overall status: **{report['status']}**  ", f"Started: {report['started']}  ",
             f"Finished: {report.get('finished', '')}", "",
             "| Table | Status | Oracle SCN | Iceberg snapshot |", "|---|---|---|---|"]
    for t in report["tables"]:
        lines.append(f"| {t['name']} | {_ICON.get(t['status'], '')} {t['status']} | {t.get('scn') or '-'} "
                     f"| {t.get('snapshot_id') or '-'} |")
    for t in report["tables"]:
        lines += ["", f"## {t['name']}: {t['status']}", "",
                  f"- Source: `{t['source_ref']}`" if "source_ref" in t else f"- Source: `{t['source']}`",
                  f"- Target: `{t['target_ref']}`" if "target_ref" in t else f"- Target: `{t['target']}`", "",
                  "| Check | Status | Seconds | Result |", "|---|---|---|---|"]
        for c in t["checks"]:
            msg = str(c["message"]).replace("|", "\\|")
            lines.append(f"| {c['check']} | {_ICON.get(c['status'], '')} {c['status']} | {c['seconds']} | {msg} |")
        for c in t["checks"]:
            # accepted deviations are shown even on PASS: they are the approval evidence for the ticket
            if c.get("details") and (c["status"] in (FAIL, WARN, ERROR) or c["details"].get("accepted")):
                d = {k: v for k, v in c["details"].items() if k != "columns"}
                body = json.dumps(jsonable(d), indent=2, ensure_ascii=False)
                if len(body) > 6000:
                    body = body[:6000] + "\n... (truncated, see report.json)"
                lines += ["", f"<details><summary>{c['check']} details</summary>", "", "```json", body,
                          "```", "", "</details>"]
    return "\n".join(lines) + "\n"
