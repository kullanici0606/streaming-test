import datetime as dt
from decimal import Decimal

import pytest

from migval.config import ConfigError, Settings, TableConfig, load_config
from migval.dialects import ORACLE, STARROCKS
from migval.normalize import normalize, normalize_key, values_equal
from migval.schema import (FAIL, PASS, WARN, ColumnPair, compatibility, match_columns, oracle_column,
                           starrocks_column)


# ---------------------------------------------------------------- config
def test_load_config_env_and_defaults(tmp_path, monkeypatch):
    monkeypatch.setenv("ORA_PW", "secret")
    p = tmp_path / "c.yaml"
    p.write_text("""
connections:
  oracle: {dsn: "h:1521/s", user: u, password: "${ORA_PW}"}
  starrocks: {host: sr, user: u, password: "${SR_PW:-dflt}", catalog: ice}
defaults: {row_compare: sample, bucket: {buckets: 64}}
tables:
  - {name: t1, source: s.t1, target: db.t1, primary_key: [id], bucket: {type: mod}}
""")
    cfg = load_config(str(p))
    assert cfg.oracle.password == "secret"
    assert cfg.starrocks.password == "dflt"
    t = cfg.table("t1")
    assert t.row_compare == "sample"
    assert t.primary_key == ["ID"]
    assert t.bucket.type == "mod" and t.bucket.buckets == 64


def test_config_rejects_unknown_keys(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text("""
connections:
  oracle: {dsn: d, user: u, password: p}
  starrocks: {host: h, user: u, password: p, catalog: c}
tables:
  - {name: t, source: S.T, target: d.t, primay_key: [ID]}
""")
    with pytest.raises(ConfigError, match="unknown keys"):
        load_config(str(p))


def test_missing_env_var(tmp_path, monkeypatch):
    monkeypatch.delenv("NOPE_X", raising=False)
    p = tmp_path / "c.yaml"
    p.write_text("connections: {oracle: {dsn: d, user: u, password: '${NOPE_X}'}}")
    with pytest.raises(ConfigError, match="NOPE_X"):
        load_config(str(p))


# ---------------------------------------------------------------- normalize
def test_normalize_semantics():
    assert normalize("") is None
    assert normalize("", empty_as_null=False) == ""
    assert normalize("AB   ", rtrim=True) == "AB"
    assert normalize(dt.date(2024, 1, 2)) == dt.datetime(2024, 1, 2)
    aware = dt.datetime(2024, 1, 1, 2, 0, tzinfo=dt.timezone(dt.timedelta(hours=2)))
    assert normalize(aware) == dt.datetime(2024, 1, 1, 0, 0)
    assert normalize(5) == Decimal(5)
    assert normalize(True) == Decimal(1)
    assert normalize(Decimal("1.5"), "float") == 1.5


def test_values_equal():
    assert values_equal(Decimal("1.50"), Decimal("1.5"))
    assert values_equal(Decimal("3"), 3)
    assert not values_equal(Decimal("0.1"), Decimal("0.10000001"))
    assert values_equal(0.1 + 0.2, 0.3, is_float=True)
    assert not values_equal(1.0, 1.1, is_float=True)
    assert values_equal(None, None) and not values_equal(None, 0)


def test_normalize_key_across_drivers():
    assert normalize_key([Decimal("42"), "AB  "]) == normalize_key([42, "AB"])
    assert normalize_key([dt.date(2024, 1, 1)]) == normalize_key([dt.datetime(2024, 1, 1)])


# ---------------------------------------------------------------- schema compatibility
def ocol(name, t, p=None, s=None, length=None):
    return oracle_column(name, t, p, s, length, "Y")


def scol(name, t):
    return starrocks_column(name, t, "YES")


@pytest.mark.parametrize("src,tgt,expected", [
    (ocol("A", "NUMBER", 9, 0), scol("a", "INT"), PASS),
    (ocol("A", "NUMBER", 12, 0), scol("a", "INT"), FAIL),
    (ocol("A", "NUMBER", 12, 0), scol("a", "BIGINT"), PASS),
    (ocol("A", "NUMBER", 12, 2), scol("a", "DECIMAL(12,2)"), PASS),
    (ocol("A", "NUMBER", 12, 2), scol("a", "DECIMAL(12,1)"), FAIL),
    (ocol("A", "NUMBER", 12, 2), scol("a", "DECIMAL(11,2)"), FAIL),
    (ocol("A", "NUMBER", 12, 2), scol("a", "DOUBLE"), WARN),
    (ocol("A", "NUMBER"), scol("a", "DECIMAL(38,10)"), WARN),
    (ocol("A", "DATE"), scol("a", "DATETIME"), PASS),
    (ocol("A", "DATE"), scol("a", "DATE"), WARN),
    (ocol("A", "TIMESTAMP(9)"), scol("a", "DATETIME"), WARN),
    (ocol("A", "TIMESTAMP(6) WITH TIME ZONE"), scol("a", "DATETIME"), PASS),
    (ocol("A", "VARCHAR2", length=100), scol("a", "VARCHAR(50)"), FAIL),
    (ocol("A", "VARCHAR2", length=100), scol("a", "VARCHAR(1048576)"), PASS),
    (ocol("A", "CLOB"), scol("a", "STRING"), PASS),
    (ocol("A", "BLOB"), scol("a", "VARBINARY"), PASS),
    (ocol("A", "XMLTYPE"), scol("a", "STRING"), WARN),
    (ocol("A", "VARCHAR2", length=10), scol("a", "INT"), FAIL),
])
def test_compatibility(src, tgt, expected):
    assert compatibility(src, tgt)[0] == expected


def test_match_columns_mapping_and_exclusion():
    t = TableConfig(name="t", source="S.T", target="d.t", primary_key=["ID"],
                    exclude_columns=["JUNK"], column_map={"CUST_NO": "customer_id"})
    src = [ocol("ID", "NUMBER", 10, 0), ocol("CUST_NO", "NUMBER", 10, 0), ocol("JUNK", "RAW"),
           ocol("GONE", "DATE")]
    tgt = [scol("id", "BIGINT"), scol("customer_id", "BIGINT"), scol("junk", "VARBINARY"),
           scol("new_col", "INT")]
    m = match_columns(t, src, tgt)
    assert [(p.src.name, p.tgt.name) for p in m.pairs] == [("ID", "id"), ("CUST_NO", "customer_id")]
    assert m.missing_in_target == ["GONE"]
    assert m.extra_in_target == ["new_col"]
    assert m.excluded == ["JUNK"]


# ---------------------------------------------------------------- SQL expressions
def test_expressions():
    pair = ColumnPair(ocol("CODE", "CHAR", length=5), scol("code", "VARCHAR(5)"), rtrim=True, empty_as_null=True)
    assert pair.src_expr() == 'RTRIM("CODE")'
    assert pair.tgt_expr() == "NULLIF(RTRIM(`code`), '')"
    tz = ColumnPair(ocol("TS", "TIMESTAMP(6) WITH TIME ZONE"), scol("ts", "DATETIME"), True, True)
    m = tz.metrics()
    assert m["day_sum"][0] == "SUM((TRUNC(SYS_EXTRACT_UTC(\"TS\")) - DATE '1970-01-01'))"
    assert m["sec_sum"][1] == "SUM((HOUR(`ts`) * 3600 + MINUTE(`ts`) * 60 + SECOND(`ts`)))"
    assert set(m) == {"non_null", "day_sum", "sec_sum", "min", "max"}


def test_table_refs():
    assert ORACLE.table_ref("S.T", 100) == "S.T AS OF SCN 100"
    assert ORACLE.table_ref("S.T", 100, 0.5) == "S.T SAMPLE (0.5) AS OF SCN 100"
    assert STARROCKS.table_ref("db.t", "ice", None) == "`ice`.`db`.`t`"
    assert STARROCKS.table_ref("c.db.t", "ice", 7) == "`c`.`db`.`t` FOR VERSION AS OF 7"
