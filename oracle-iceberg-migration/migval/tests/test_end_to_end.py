"""End-to-end run of all checks against SQLite-backed fake Oracle/StarRocks connectors.

SQLite understands nearly all generated SQL for numeric/string columns once table references and
placeholders are rewritten, which exercises the runner, every check and the report writer.
"""
import json
import os
import re
import sqlite3

import pytest

from migval.config import BucketSpec, Config, CustomCheck, OracleConn, PartitionSpec, Settings, StarRocksConn, TableConfig
from migval.connectors import Connector
from migval.dialects import ORACLE, STARROCKS
from migval.runner import exit_code, run

SRC_COLS = [  # name, data_type, precision, scale, char_length, nullable
    ("ID", "NUMBER", 10, 0, 0, "N"),
    ("AMOUNT", "NUMBER", 12, 2, 0, "Y"),
    ("NAME", "VARCHAR2", None, None, 50, "Y"),
    ("CODE", "CHAR", None, None, 3, "Y"),
    ("RATE", "BINARY_DOUBLE", None, None, 0, "Y"),
    ("REGION", "VARCHAR2", None, None, 10, "Y"),
]
TGT_COLS = [  # Field, Type, Null
    ("id", "BIGINT", "NO"),
    ("amount", "DECIMAL(12,2)", "YES"),
    ("name", "VARCHAR(1048576)", "YES"),
    ("code", "VARCHAR(1048576)", "YES"),
    ("rate", "DOUBLE", "YES"),
    ("region", "VARCHAR(1048576)", "YES"),
]


def make_rows(n=500):
    rows = []
    for i in range(1, n + 1):
        rows.append((i, round(i * 1.25, 2), None if i % 7 == 0 else f"name {i}", "AB ",
                     i / 3.0, ["EU", "US", "APAC"][i % 3]))
    return rows


class FakeDB(Connector):
    def __init__(self, dialect, ref, rows, meta, meta_marker):
        self.dialect, self.ref, self.meta, self.meta_marker = dialect, ref, meta, meta_marker
        self.db = sqlite3.connect(":memory:", check_same_thread=False)
        self.db.create_function("MOD", 2, lambda a, b: None if a is None else int(a) % int(b))
        self.db.create_function("CHAR_LENGTH", 1, lambda s: None if s is None else len(s))
        self.db.execute("CREATE TABLE t (id INTEGER, amount REAL, name TEXT, code TEXT, rate REAL, region TEXT)")
        self.db.executemany("INSERT INTO t VALUES (?,?,?,?,?,?)", rows)

    def query(self, sql, params=None):
        if self.meta_marker in sql:
            return [], list(self.meta)
        sql = sql.replace(self.ref, "t")
        sql = re.sub(r":\d+", "?", sql).replace("%s", "?")
        cur = self.db.execute(sql, list(params or []))
        cols = [d[0] for d in cur.description] if cur.description else []
        return cols, cur.fetchall()

    def iter_rows(self, sql, params=None, batch=10_000):
        yield from self.query(sql, params)[1]

    def current_scn(self):
        return None


def make_cfg(tmp_path, **table_kw):
    t = TableConfig(name="orders", source="SRC.ORDERS", target="sales.orders", primary_key=["ID"],
                    use_flashback=False, snapshot_id=99,
                    partition=PartitionSpec(column="REGION", granularity="value"), **table_kw)
    return Config(OracleConn("d", "u", "p"), StarRocksConn("h", "u", "p", "ice"),
                  Settings(output_dir=str(tmp_path)), [t])


def connect_factory(src_rows, tgt_rows):
    tgt_tbl = STARROCKS.table_ref("sales.orders", "ice", 99)
    return lambda: (FakeDB(ORACLE, "SRC.ORDERS", src_rows, SRC_COLS, "all_tab_columns"),
                    FakeDB(STARROCKS, tgt_tbl, tgt_rows, TGT_COLS, "DESC "))


def checks_by_name(report):
    return {c["check"]: c for c in report["tables"][0]["checks"]}


def test_identical_tables_pass(tmp_path):
    rows = make_rows()
    # target stores CHAR without padding and '' instead of NULL: both are normalised away
    tgt = [(r[0], r[1], "" if r[2] is None else r[2], r[3].rstrip(), r[4], r[5]) for r in rows]
    cfg = make_cfg(tmp_path, bucket=BucketSpec(buckets=16),
                   custom_checks=[CustomCheck("total", "SELECT SUM(amount) FROM {source}",
                                              "SELECT SUM(amount) FROM {target}")])
    report = run(cfg, connect=connect_factory(rows, tgt))
    by = checks_by_name(report)
    for name in ("schema", "row_count", "partition_counts", "column_profile", "bucket_fingerprint",
                 "row_diff", "target_pk_unique", "custom:total"):
        assert by[name]["status"] == "PASS", (name, by[name])
    assert exit_code(report, fail_on_warn=False) == 0
    assert os.path.exists(os.path.join(report["output_dir"], "report.md"))
    with open(os.path.join(report["output_dir"], "report.json")) as fh:
        assert json.load(fh)["tables"][0]["name"] == "orders"


@pytest.mark.parametrize("mode", ["bucketed", "full"])
def test_defects_are_found(tmp_path, mode):
    rows = make_rows()
    tgt = [list(r) for r in rows]
    tgt[10][1] = tgt[10][1] + 0.01            # changed amount (id 11)
    tgt[20][2] = "name 21 truncated"[:6]      # truncated string (id 21)
    del tgt[30]                               # missing row (id 31)
    tgt.append([9999, 1.0, "x", "AB", 1.0, "EU"])  # extra row
    tgt.append(list(tgt[0]))                  # duplicate key id 1
    cfg = make_cfg(tmp_path, row_compare=mode)
    report = run(cfg, connect=connect_factory(rows, [tuple(r) for r in tgt]))
    by = checks_by_name(report)
    assert by["row_count"]["status"] == "FAIL"
    assert by["partition_counts"]["status"] == "FAIL"
    assert by["column_profile"]["status"] == "FAIL"
    assert by["target_pk_unique"]["details"]["duplicated_keys"] == 1
    d = by["row_diff"]["details"]
    assert by["row_diff"]["status"] == "FAIL"
    assert d["missing_in_target"] == 1 and d["samples"]["missing_in_target"] == [[31]]
    assert d["extra_in_target"] == 1
    assert d["changed"] == 2
    assert set(d["changed_by_column"]) == {"AMOUNT", "NAME"}
    assert exit_code(report, fail_on_warn=False) == 1


def test_float_tolerance(tmp_path):
    rows = make_rows(50)
    tgt = [(r[0], r[1], r[2], r[3], r[4] * (1 + 1e-12), r[5]) for r in rows]
    report = run(make_cfg(tmp_path, row_compare="full"), connect=connect_factory(rows, tgt))
    by = checks_by_name(report)
    assert by["column_profile"]["status"] == "PASS"
    assert by["row_diff"]["status"] == "PASS"
