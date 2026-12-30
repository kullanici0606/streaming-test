"""Command line interface: ``migval run|ping|list``."""
from __future__ import annotations

import argparse
import logging
import sys

from .config import ALL_CHECKS, ConfigError, load_config


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="migval", description="Validate Oracle -> Iceberg (StarRocks) migrations")
    sub = p.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="run validation checks")
    run.add_argument("-c", "--config", required=True)
    run.add_argument("-t", "--table", action="append", help="table name from config (repeatable); default all")
    run.add_argument("--checks", help=f"comma-separated subset of: {','.join(ALL_CHECKS)}")
    run.add_argument("-o", "--output-dir", help="override settings.output_dir")
    run.add_argument("--fail-on-warn", action="store_true", help="exit 1 on WARN too")
    run.add_argument("-v", "--verbose", action="store_true", help="log SQL statements")

    ping = sub.add_parser("ping", help="test both connections")
    ping.add_argument("-c", "--config", required=True)

    ls = sub.add_parser("list", help="list configured tables")
    ls.add_argument("-c", "--config", required=True)
    return p


def main(argv=None) -> int:
    args = _parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if getattr(args, "verbose", False) else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    try:
        cfg = load_config(args.config)
    except (ConfigError, OSError) as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2

    if args.cmd == "list":
        for t in cfg.tables:
            print(f"{t.name:30} {t.source:40} -> {t.target}")
        return 0

    if args.cmd == "ping":
        from .connectors import OracleConnector, StarRocksConnector
        rc = 0
        for label, factory, sql in (
            ("oracle", lambda: OracleConnector(cfg.oracle), "SELECT banner FROM v$version WHERE ROWNUM = 1"),
            ("starrocks", lambda: StarRocksConnector(cfg.starrocks), "SELECT current_version()"),
        ):
            try:
                conn = factory()
                try:
                    print(f"{label}: OK ({conn.scalar(sql)})")
                except Exception:
                    print(f"{label}: OK (connected)")
                conn.close()
            except Exception as exc:
                print(f"{label}: FAILED {type(exc).__name__}: {exc}", file=sys.stderr)
                rc = 2
        return rc

    from .runner import exit_code, run
    checks = [c.strip() for c in args.checks.split(",")] if args.checks else None
    if checks and set(checks) - set(ALL_CHECKS):
        print(f"unknown checks: {sorted(set(checks) - set(ALL_CHECKS))}", file=sys.stderr)
        return 2
    try:
        report = run(cfg, args.table, checks, args.output_dir)
    except ConfigError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        logging.exception("validation run failed")
        print(f"run failed: {exc}", file=sys.stderr)
        return 2
    print()
    for t in report["tables"]:
        print(f"{t['status']:6} {t['name']}")
    print(f"\nReports: {report['output_dir']}/report.md and report.json")
    return exit_code(report, args.fail_on_warn or cfg.settings.fail_on_warn)


if __name__ == "__main__":
    sys.exit(main())
