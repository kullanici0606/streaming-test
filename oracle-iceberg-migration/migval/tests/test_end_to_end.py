"""End-to-end run of all checks against SQLite-backed fake Oracle/StarRocks connectors.

SQLite understands nearly all generated SQL for numeric/string columns once table references and
placeholders are rewritten, which exercises the runner, every check and the report writer.
"""
import json
import os
import re
import sqlite3
from decimal import ROUND_DOWN, Decimal

import pytest

from migval.config import AcceptedType, BucketSpec, Config, CustomCheck, OracleConn, PartitionSpec, Settings, StarRocksConn, TableConfig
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


def sql_trunc(x, k):
    """Oracle TRUNC(n, k) for numbers; SQLite only has a 1-argument trunc()."""
    if x is None:
        return None
    q = Decimal(repr(x) if isinstance(x, float) else x).quantize(Decimal(1).scaleb(-int(k)), rounding=ROUND_DOWN)
    return float(q) if isinstance(x, float) else int(q)


class FakeDB(Connector):
    def __init__(self, dialect, ref, rows, meta, meta_marker, canned=None):
        self.dialect, self.ref, self.meta, self.meta_marker = dialect, ref, meta, meta_marker
        self.canned = canned or {}    # SQL marker -> (columns, rows) or an exception to raise
        self.db = sqlite3.connect(":memory:", check_same_thread=False)
        self.db.create_function("MOD", 2, lambda a, b: None if a is None else int(a) % int(b))
        self.db.create_function("CHAR_LENGTH", 1, lambda s: None if s is None else len(s))
        self.db.create_function("TRUNC", 2, sql_trunc)
        cols = [m[0].lower() for m in meta]
        self.db.execute(f"CREATE TABLE t ({', '.join(cols)})")
        self.db.executemany(f"INSERT INTO t VALUES ({', '.join('?' * len(cols))})", rows)

    def query(self, sql, params=None):
        if self.meta_marker in sql:
            return [], list(self.meta)
        for marker, answer in self.canned.items():
            if marker in sql:
                if isinstance(answer, Exception):
                    raise answer
                return answer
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


SR_FULL_COLUMNS = ["Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"]


def comment_answers(table_comment=None, col_comments=None, tgt_table_comment=None, tgt_col_comments=None,
                    tgt_cols=None):
    """Canned answers for the comment queries. Defaults: no comments anywhere."""
    src = {"all_tab_comments": (["COMMENTS"], [(table_comment,)]),
           "all_col_comments": (["COLUMN_NAME", "COMMENTS"], list((col_comments or {}).items()))}
    names = [c[0] for c in (tgt_cols or TGT_COLS)]
    tc = tgt_col_comments or {}
    clause = f'\nCOMMENT "{tgt_table_comment}"' if tgt_table_comment else ""
    tgt = {"SHOW FULL COLUMNS": (SR_FULL_COLUMNS, [(n, "x", "", "YES", "", None, "", "", tc.get(n, ""))
                                                    for n in names]),
           "SHOW CREATE TABLE": (["Table", "Create Table"],
                                 [("orders", f"CREATE TABLE `orders` (\n  `id` bigint\n){clause}\n"
                                             'PROPERTIES ("location" = "s3://b/orders");')])}
    return src, tgt


def connect_factory(src_rows, tgt_rows, src_cols=SRC_COLS, tgt_cols=TGT_COLS, comments=None):
    tgt_tbl = STARROCKS.table_ref("sales.orders", "ice", 99)
    src_c, tgt_c = comments or comment_answers(tgt_cols=tgt_cols)
    return lambda: (FakeDB(ORACLE, "SRC.ORDERS", src_rows, src_cols, "all_tab_columns", src_c),
                    FakeDB(STARROCKS, tgt_tbl, tgt_rows, tgt_cols, "DESC ", tgt_c))


def with_types(cols, **types):
    """Copy of a column metadata list with some types replaced: NAME=(type, precision, scale) or type."""
    out = []
    for c in cols:
        new = types.get(c[0].upper())
        if new is None:
            out.append(c)
        elif isinstance(new, tuple):
            out.append((c[0], *new, *c[4:]))
        else:
            out.append((c[0], new, *c[2:]))
    return out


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
    assert by["comments"]["status"] == "SKIP"          # no comments in the fake Oracle table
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


# ---------------------------------------------------------------- number_fit
PLAIN_ID = with_types(SRC_COLS, ID=("NUMBER", None, None))


def number_fit_run(tmp_path, tgt_cols, src_cols=PLAIN_ID, rows=None, **table_kw):
    rows = rows or make_rows(100)
    cfg = make_cfg(tmp_path, bucket=BucketSpec(type="mod", column="ID", buckets=16), **table_kw)
    report = run(cfg, connect=connect_factory(rows, rows, src_cols, tgt_cols))
    return report, checks_by_name(report)


def test_number_fit_existing_mappings_pass(tmp_path):
    report, by = number_fit_run(tmp_path, TGT_COLS, src_cols=SRC_COLS)
    assert by["number_fit"]["status"] == "PASS", by["number_fit"]
    assert by["number_fit"]["details"]["findings"] == []


@pytest.mark.parametrize("decimal_type", ["DECIMAL(38,10)", "DECIMAL(38,9)"])   # Spark, dlt defaults
def test_number_fit_flags_excess_scale(tmp_path, decimal_type):
    report, by = number_fit_run(tmp_path, with_types(TGT_COLS, ID=decimal_type))
    nf = by["number_fit"]
    assert nf["status"] == "FAIL"
    [f] = nf["details"]["findings"]
    assert (f["column"], f["finding"], f["needed_scale"]) == ("ID", "deviation", 0)
    # the values are equal, so every value check still passes
    for name in ("schema", "column_profile", "bucket_fingerprint", "row_diff"):
        assert by[name]["status"] == "PASS", (name, by[name])
    assert exit_code(report, fail_on_warn=False) == 1


def test_number_fit_profiles_scale_with_nulls(tmp_path):
    rows = [(r[0], None if r[0] % 5 == 0 else r[1], *r[2:]) for r in make_rows(100)]  # amounts: x.25/x.5/x.75
    src = with_types(SRC_COLS, AMOUNT=("NUMBER", None, None))
    report, by = number_fit_run(tmp_path, with_types(TGT_COLS, AMOUNT="DECIMAL(38,9)"), src_cols=src, rows=rows)
    [f] = by["number_fit"]["details"]["findings"]
    assert (f["column"], f["finding"], f["needed_scale"]) == ("AMOUNT", "deviation", 2)
    report, by = number_fit_run(tmp_path, with_types(TGT_COLS, AMOUNT="DECIMAL(38,2)"), src_cols=src, rows=rows)
    assert by["number_fit"]["status"] == "PASS", by["number_fit"]
    report, by = number_fit_run(tmp_path, with_types(TGT_COLS, AMOUNT="DECIMAL(38,1)"), src_cols=src, rows=rows)
    [f] = by["number_fit"]["details"]["findings"]
    assert (f["finding"], f["status"]) == ("data_loss", "FAIL")


def test_number_fit_accepted(tmp_path):
    acc = {"ID": AcceptedType("DECIMAL(38, 10)", "MIG-123: consumers cast to bigint", "jane")}
    report, by = number_fit_run(tmp_path, with_types(TGT_COLS, ID="decimal128(38,10)"), accepted_types=acc)
    nf = by["number_fit"]
    assert nf["status"] == "PASS", nf
    assert nf["details"]["accepted"] == 1
    assert nf["details"]["findings"][0]["accepted"]["reason"] == "MIG-123: consumers cast to bigint"
    assert exit_code(report, fail_on_warn=False) == 0
    with open(os.path.join(report["output_dir"], "report.md")) as fh:
        assert "MIG-123: consumers cast to bigint" in fh.read()


def test_number_fit_acceptance_for_other_type(tmp_path):
    acc = {"ID": AcceptedType("decimal(38,10)", "old table", None),
           "NAME": AcceptedType("decimal(38,2)", "stale entry", None)}
    report, by = number_fit_run(tmp_path, with_types(TGT_COLS, ID="DECIMAL(38,6)"), accepted_types=acc)
    nf = by["number_fit"]
    assert nf["status"] == "FAIL"
    assert "acceptance is for decimal(38,10) but target is DECIMAL(38,6)" in nf["details"]["findings"][0]["message"]
    assert nf["details"]["unused_acceptances"] == ["NAME"]


def test_schema_warns_on_plain_number_without_number_fit(tmp_path):
    rows = make_rows(20)
    cfg = make_cfg(tmp_path)
    tgt = with_types(TGT_COLS, ID="DECIMAL(38,10)")
    report = run(cfg, only_checks=["schema"], connect=connect_factory(rows, rows, PLAIN_ID, tgt))
    by = checks_by_name(report)
    assert "number_fit" not in by
    assert by["schema"]["status"] == "WARN"
    assert "number_fit is not run" in by["schema"]["details"]["issues"][0]["message"]


# ---------------------------------------------------------------- comments
def comments_run(tmp_path, comments, **table_kw):
    rows = make_rows(20)
    report = run(make_cfg(tmp_path, **table_kw), only_checks=["schema", "comments"],
                 connect=connect_factory(rows, rows, comments=comments))
    return report, checks_by_name(report)["comments"]


ORA_COMMENTS = {"ID": "Order id", "AMOUNT": "Net amount\n in EUR", "NAME": "Customer name"}


def test_comments_copied(tmp_path):
    report, c = comments_run(tmp_path, comment_answers(
        "Orders", ORA_COMMENTS, "Orders",
        {"id": "Order id", "amount": "Net amount in EUR", "name": "Customer name", "rate": "extra"}))
    assert c["status"] == "PASS", c
    assert c["details"]["extra_in_target"] == ["RATE"]


def test_comments_missing_and_different(tmp_path):
    report, c = comments_run(tmp_path, comment_answers("Orders", ORA_COMMENTS, None, {"id": "Order ID"}))
    assert c["status"] == "WARN"
    assert c["message"] == "table comment missing; 2 of 3 column comments missing, 1 different"
    assert c["details"]["missing_in_target"] == ["AMOUNT", "NAME"]
    assert c["details"]["different"] == [{"column": "ID", "source": "Order id", "target": "Order ID"}]
    assert exit_code(report, fail_on_warn=False) == 0
    assert exit_code(report, fail_on_warn=True) == 1


def test_comments_follow_column_map(tmp_path):
    cols = [("order_no" if c[0] == "id" else c[0], *c[1:]) for c in TGT_COLS]
    rows = make_rows(20)
    cfg = make_cfg(tmp_path, column_map={"ID": "order_no"})
    comments = comment_answers(None, {"ID": "Order id"}, None, {"order_no": "Order id"}, tgt_cols=cols)
    report = run(cfg, only_checks=["schema", "comments"],
                 connect=connect_factory(rows, rows, tgt_cols=cols, comments=comments))
    assert checks_by_name(report)["comments"]["status"] == "PASS"


def test_comments_target_not_exposed(tmp_path):
    src, _ = comment_answers("Orders", ORA_COMMENTS)
    tgt = {"SHOW FULL COLUMNS": RuntimeError("not supported"), "SHOW CREATE TABLE": RuntimeError("no")}
    report, c = comments_run(tmp_path, (src, tgt))
    assert (c["status"], c["message"]) == ("SKIP", "target does not expose comments")
    tgt = {"SHOW FULL COLUMNS": (["Field", "Type"], [("id", "bigint")]),
           "SHOW CREATE TABLE": RuntimeError("no")}
    report, c = comments_run(tmp_path, (src, tgt))
    assert c["status"] == "SKIP"


# ---------------------------------------------------------------- ignore_target_columns
def test_dlt_columns_ignored(tmp_path):
    rows = make_rows(30)
    tgt_cols = TGT_COLS + [("_dlt_load_id", "VARCHAR(65533)", "NO"), ("_dlt_id", "VARCHAR(65533)", "NO")]
    tgt_rows = [r + ("1767000000.123", f"id{r[0]}") for r in rows]
    for ignore, expected in (([], "WARN"), (["_dlt_*"], "PASS")):
        report = run(make_cfg(tmp_path, ignore_target_columns=ignore, row_compare="full"),
                     connect=connect_factory(rows, tgt_rows, tgt_cols=tgt_cols))
        by = checks_by_name(report)
        assert by["schema"]["status"] == expected, by["schema"]
        assert by["row_diff"]["status"] == "PASS" and by["column_profile"]["status"] == "PASS"
    assert by["schema"]["details"]["ignored_in_target"] == ["_dlt_load_id", "_dlt_id"]
    assert "2 ignored in target (_dlt_load_id, _dlt_id)" in by["schema"]["message"]
