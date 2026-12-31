import argparse
import json
from pathlib import Path

import pytest

from migval_agent.cli import cmd_init
from migval_agent.local_tools import Workspace


@pytest.fixture
def config_dir(tmp_path, monkeypatch):
    monkeypatch.delenv("ORACLE_PASSWORD", raising=False)
    monkeypatch.delenv("STARROCKS_PASSWORD", raising=False)
    d = tmp_path / "config"
    cmd_init(argparse.Namespace(config_dir=str(d), oracle_dsn="ora:1521/PDB", oracle_user="MIGVAL",
                                starrocks_host="sr", starrocks_port=9030, starrocks_user="migval",
                                catalog="iceberg_catalog"))
    return d


class FakeRunner:
    """Stands in for `python -m migval.cli run`: records the command and writes a report.json."""

    def __init__(self, tables=None, rc=1):
        self.calls, self.rc = [], rc
        self.tables = tables or [{
            "name": "orders", "status": "FAIL",
            "checks": [
                {"check": "row_count", "status": "PASS", "message": "source=10 target=10 diff=+0", "details": {}},
                {"check": "row_diff", "status": "FAIL", "message": "1 changed", "details": {
                    "changed": 1, "samples": {"changed": [{"key": [7], "columns": [{"column": "AMOUNT",
                                                                                     "source": "12.50",
                                                                                     "target": "12.55"}]}],
                                              "missing_in_target": []}}},
            ]}]

    def __call__(self, cmd, cwd):
        self.calls.append((cmd, cwd))
        out = Path(cwd) / "reports" / "20261231_120000"
        out.mkdir(parents=True)
        (out / "report.json").write_text(json.dumps({"tables": self.tables}))
        return self.rc, "FAIL   orders\n\nReports: reports/20261231_120000/report.md and report.json\n", ""


@pytest.fixture
def make_ws(config_dir):
    def make(answers=("y",), **kw):
        answers = list(answers)
        prompts = []

        def approve(prompt):
            prompts.append(prompt)
            return answers.pop(0)
        ws = Workspace(str(config_dir), approve, lambda q: "ORDER_ID", runner=kw.pop("runner", FakeRunner()), **kw)
        ws.prompts = prompts
        return ws
    return make


ORDERS = {"name": "orders", "source": "SALES.ORDERS", "target": "sales.orders", "primary_key": ["ORDER_ID"],
          "partition": {"column": "ORDER_DATE", "granularity": "month"}}
