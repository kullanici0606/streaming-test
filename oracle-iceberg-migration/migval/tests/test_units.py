import datetime as dt
from decimal import Decimal

import pytest

from migval.config import AcceptedType, ConfigError, Settings, TableConfig, load_config
from migval.dialects import ORACLE, STARROCKS
from migval.normalize import normalize, normalize_key, values_equal
from migval.schema import (DATA_LOSS, DEVIATION, FAIL, NO_DATA, NUMBER_FIT_OK, PASS, WARN, ColumnPair,
                           compatibility, match_columns, normalize_comment, number_fit, oracle_column,
                           parse_table_comment, starrocks_column, type_key)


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
    (ocol("A", "NUMBER"), scol("a", "DECIMAL(38,10)"), PASS),     # scale/range: number_fit
    (ocol("A", "NUMBER"), scol("a", "DOUBLE"), WARN),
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


@pytest.mark.parametrize("type_str,expected", [
    ("decimal(38,10)", ("decimal", 38, 10)),
    ("DECIMAL(38, 10)", ("decimal", 38, 10)),
    ("decimal128(38,10)", ("decimal", 38, 10)),
    ("DECIMAL64(18, 2)", ("decimal", 18, 2)),
    ("decimalv3(10,0)", ("decimal", 10, 0)),
    ("bigint", ("bigint", None, None)),
])
def test_starrocks_decimal_spellings(type_str, expected):
    c = scol("a", type_str)
    assert type_key(c) == expected
    assert c.kind == ("decimal" if expected[0] == "decimal" else "integer")


# ---------------------------------------------------------------- number_fit rule
def prof(min_, max_, scale=None, non_null=5):
    return {"non_null": non_null, "min": Decimal(min_), "max": Decimal(max_), "scale": scale}


@pytest.mark.parametrize("src,tgt,profile,expected", [
    # declared NUMBER(p,s): the declared scale counts, no data needed
    (ocol("A", "NUMBER", 10, 0), scol("a", "BIGINT"), None, NUMBER_FIT_OK),
    (ocol("A", "NUMBER", 10, 0), scol("a", "DECIMAL(10,0)"), None, NUMBER_FIT_OK),
    (ocol("A", "NUMBER", 10, 0), scol("a", "DECIMAL(38,10)"), None, DEVIATION),
    (ocol("A", "NUMBER", 12, 2), scol("a", "DECIMAL(12,2)"), None, NUMBER_FIT_OK),
    (ocol("A", "NUMBER", 12, 2), scol("a", "DECIMAL(38,2)"), None, NUMBER_FIT_OK),
    (ocol("A", "NUMBER", 12, 2), scol("a", "DECIMAL(38,9)"), None, DEVIATION),
    (ocol("A", "NUMBER", 12, 2), scol("a", "DECIMAL(12,1)"), None, DATA_LOSS),
    (ocol("A", "NUMBER", 5, -2), scol("a", "DECIMAL(7,0)"), None, NUMBER_FIT_OK),
    # plain NUMBER: decided by the data
    (ocol("A", "NUMBER"), scol("a", "DECIMAL(38,10)"), prof(-5, 12312, 0), DEVIATION),    # Spark default
    (ocol("A", "NUMBER"), scol("a", "DECIMAL(38,9)"), prof(-5, 12312, 0), DEVIATION),     # dlt default
    (ocol("A", "NUMBER"), scol("a", "BIGINT"), prof(-5, 12312, 0), NUMBER_FIT_OK),
    (ocol("A", "NUMBER"), scol("a", "DECIMAL(38,0)"), prof(-5, 12312, 0), NUMBER_FIT_OK),
    (ocol("A", "NUMBER"), scol("a", "DECIMAL(38,2)"), prof("0.5", "99.25", 2), NUMBER_FIT_OK),
    (ocol("A", "NUMBER"), scol("a", "DECIMAL(38,2)"), prof("0.5", "99.125", 3), DATA_LOSS),
    (ocol("A", "NUMBER"), scol("a", "BIGINT"), prof("0.5", "99", 1), DATA_LOSS),
    (ocol("A", "NUMBER"), scol("a", "DECIMAL(38,10)"), prof(0, 10 ** 28, 0), DATA_LOSS),   # 29 digits
    (ocol("A", "NUMBER"), scol("a", "BIGINT"), prof(0, 2 ** 63, 0), DATA_LOSS),
    (ocol("A", "NUMBER"), scol("a", "DECIMAL(38,10)"), prof("0.1", "0.0000000001", 10), NUMBER_FIT_OK),
    (ocol("A", "NUMBER"), scol("a", "DECIMAL(38,10)"), prof(0, 0, None, non_null=0), NO_DATA),
    # INTEGER / NUMBER(*,0): declared scale 0, data only needed for the range
    (ocol("A", "NUMBER", None, 0), scol("a", "DECIMAL(38,10)"), prof(1, 9), DEVIATION),
    (ocol("A", "NUMBER", None, 0), scol("a", "INT"), prof(1, 2 ** 31), DATA_LOSS),
])
def test_number_fit_rule(src, tgt, profile, expected):
    assert number_fit(src, tgt, profile)[0] == expected


def test_number_fit_messages():
    finding, msg, info = number_fit(ocol("A", "NUMBER"), scol("a", "DECIMAL(38,10)"), prof(1, 9, 0))
    assert msg == "uses 10 decimals, needs 0" and info["needed_scale"] == 0
    finding, msg, _ = number_fit(ocol("A", "NUMBER"), scol("a", "DECIMAL(38,2)"), prof(1, 9, 3))
    assert msg == "values have more than 2 decimals, DECIMAL(38,2) keeps 2"


def test_needed_scale_sql():
    sql = ORACLE.needed_scale('"X"', 2)
    assert sql == ('MAX(CASE WHEN "X" IS NULL THEN NULL WHEN "X" = TRUNC("X", 0) THEN 0 '
                   'WHEN "X" = TRUNC("X", 1) THEN 1 WHEN "X" = TRUNC("X", 2) THEN 2 ELSE 3 END)')


# ---------------------------------------------------------------- accepted_types config
CONN = """
connections:
  oracle: {dsn: d, user: u, password: p}
  starrocks: {host: h, user: u, password: p, catalog: c}
"""


def test_accepted_types_parsed(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(CONN + """
tables:
  - name: t
    source: S.T
    target: d.t
    accepted_types:
      order_id: {target_type: "decimal(38,10)", reason: "MIG-1", approved_by: jane}
""")
    a = load_config(str(p)).table("t").accepted_types
    assert a == {"ORDER_ID": AcceptedType("decimal(38,10)", "MIG-1", "jane")}


@pytest.mark.parametrize("entry,match", [
    ('{target_type: "decimal(38,10)"}', "missing keys"),
    ('{target_type: "decimal(38,10)", reason: ""}', "non-empty"),
    ('{target_type: "decimal(38,10)", reason: r, aproved_by: x}', "unknown keys"),
    ('"decimal(38,10)"', "expected"),
])
def test_accepted_types_invalid(tmp_path, entry, match):
    p = tmp_path / "c.yaml"
    p.write_text(CONN + f"""
tables:
  - {{name: t, source: S.T, target: d.t, accepted_types: {{X: {entry}}}}}
""")
    with pytest.raises(ConfigError, match=match):
        load_config(str(p))


def test_accepted_types_not_in_defaults(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(CONN + """
defaults:
  accepted_types: {X: {target_type: "decimal(38,10)", reason: r}}
tables:
  - {name: t, source: S.T, target: d.t}
""")
    with pytest.raises(ConfigError, match="per table"):
        load_config(str(p))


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


def test_ignore_target_columns():
    t = TableConfig(name="t", source="S.T", target="d.t", ignore_target_columns=["_DLT_*", "etl_ts"])
    src = [ocol("ID", "NUMBER", 10, 0)]
    tgt = [scol("id", "BIGINT"), scol("_dlt_load_id", "VARCHAR(65533)"), scol("_dlt_id", "VARCHAR(65533)"),
           scol("ETL_TS", "DATETIME"), scol("surprise", "INT")]
    m = match_columns(t, src, tgt)
    assert m.ignored_in_target == ["_dlt_load_id", "_dlt_id", "ETL_TS"]
    assert m.extra_in_target == ["surprise"]           # anything else is still reported
    assert [p.tgt.name for p in m.pairs] == ["id"]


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


# ---------------------------------------------------------------- comments
def test_normalize_comment():
    assert normalize_comment(None) == normalize_comment("") == normalize_comment("  ") == ""
    assert normalize_comment(" Net amount\n   in EUR ") == "Net amount in EUR"


@pytest.mark.parametrize("ddl,expected", [
    ('CREATE TABLE `t` (\n  `id` bigint COMMENT "col"\n)\nCOMMENT "Orders"\nPROPERTIES ("location" = "s3://x");',
     "Orders"),
    ('CREATE TABLE `t` (\n  `id` bigint COMMENT "col"\n)\nCOMMENT "say \\"hi\\""\nPROPERTIES ("a" = "b");',
     'say "hi"'),
    ('CREATE TABLE `t` (\n  `id` bigint\n)\nPROPERTIES ("comment" = "From props", "location" = "s3://x");',
     "From props"),
    ('CREATE TABLE `t` (\n  `id` bigint COMMENT "only a column comment"\n)\nPROPERTIES ("location" = "s3://x");',
     ""),
])
def test_parse_table_comment(ddl, expected):
    assert parse_table_comment(ddl) == expected


# ---------------------------------------------------------------- include: one file per table
def write_layout(tmp_path, tables):
    (tmp_path / "tables.d").mkdir()
    (tmp_path / "migval.yaml").write_text(CONN + """
defaults: {row_compare: sample, bucket: {buckets: 64}}
include: ["tables.d/*.yaml"]
tables:
  - {name: inline, source: S.INLINE, target: d.inline}
""")
    for fname, body in tables.items():
        (tmp_path / "tables.d" / fname).write_text(body)
    return str(tmp_path / "migval.yaml")


def test_include_table_files(tmp_path):
    path = write_layout(tmp_path, {
        "orders.yaml": "{name: orders, source: S.ORDERS, target: d.orders, bucket: {type: mod}}",
        "customers.yaml": "{name: customers, source: S.CUST, target: d.cust, row_compare: full}",
    })
    cfg = load_config(path)
    assert [t.name for t in cfg.tables] == ["inline", "customers", "orders"]   # inline, then sorted files
    orders = cfg.table("orders")
    assert orders.row_compare == "sample" and orders.bucket.type == "mod" and orders.bucket.buckets == 64
    assert cfg.table("customers").row_compare == "full"


def test_include_errors_name_the_file(tmp_path):
    path = write_layout(tmp_path, {"orders.yaml": "{name: orders, source: S.ORDERS, target: d.o, primay_key: [ID]}"})
    with pytest.raises(ConfigError, match=r"tables.d/orders.yaml: table orders: unknown keys"):
        load_config(path)


def test_include_duplicate_names(tmp_path):
    path = write_layout(tmp_path, {"a.yaml": "{name: inline, source: S.A, target: d.a}"})
    with pytest.raises(ConfigError, match=r"'inline' is used twice \(migval.yaml and tables.d/a.yaml\)"):
        load_config(path)


def test_parse_table_alone():
    from migval.config import parse_table
    t = parse_table({"name": "t", "source": "S.T", "target": "d.t"}, {"row_compare": "none"})
    assert t.row_compare == "none"
    with pytest.raises(ConfigError, match="x.yaml: expected a mapping"):
        parse_table(["not", "a", "mapping"], where="x.yaml")
