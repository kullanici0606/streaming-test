import yaml

from conftest import ORDERS, FakeRunner
from migval_agent.local_tools import GENERATED_MARKER


def test_write_validate_and_list(make_ws, config_dir):
    ws = make_ws()
    r = ws.write_table_config({"table": dict(ORDERS)})
    assert r["ok"], r
    text = (config_dir / "tables.d" / "orders.yaml").read_text()
    assert text.startswith(GENERATED_MARKER)
    assert list(yaml.safe_load(text))[:3] == ["name", "source", "target"]
    v = ws.validate_config({})
    assert v["ok"] and v["result"] == [{"name": "orders", "source": "SALES.ORDERS", "target": "sales.orders"}]
    assert any("ORACLE_PASSWORD" in w for w in v["warnings"])          # validated without the real passwords
    assert ws.list_table_configs({})["result"][0]["generated"] is True


def test_invalid_table_is_not_written(make_ws, config_dir):
    ws = make_ws()
    r = ws.write_table_config({"table": {**ORDERS, "primay_key": ["X"]}})
    assert not r["ok"] and "unknown keys" in r["errors"][0]
    r = ws.write_table_config({"table": {**ORDERS, "row_compare": "everything"}})
    assert not r["ok"] and "row_compare" in r["errors"][0]
    assert not (config_dir / "tables.d" / "orders.yaml").exists()


def test_table_names_cannot_escape_the_directory(make_ws):
    ws = make_ws()
    for bad in ("../migval", "Orders", "a/b", ""):
        r = ws.write_table_config({"table": {**ORDERS, "name": bad}})
        assert not r["ok"] and "invalid table name" in r["errors"][0], bad
        assert not ws.read_table_config({"name": bad}).get("ok")


def test_human_keys_are_never_changed_by_the_agent(make_ws, config_dir):
    ws = make_ws()
    assert ws.write_table_config({"table": dict(ORDERS)})["ok"]
    path = config_dir / "tables.d" / "orders.yaml"
    # a human approves a deviation and pins the snapshot, keeping the generated header
    with path.open("a") as fh:
        fh.write("accepted_types:\n  ORDER_ID: {target_type: 'decimal(38,10)', reason: 'MIG-1'}\nsnapshot_id: 42\n")
    r = ws.write_table_config({"table": {**ORDERS, "row_compare": "full", "scn": 1,
                                         "accepted_types": {"X": {"target_type": "int", "reason": "agent"}}}})
    assert r["ok"], r
    saved = yaml.safe_load(path.read_text())
    assert saved["row_compare"] == "full"
    assert saved["snapshot_id"] == 42 and "scn" not in saved
    assert saved["accepted_types"] == {"ORDER_ID": {"target_type": "decimal(38,10)", "reason": "MIG-1"}}
    assert any("ignored" in n for n in r["notes"]) and any("kept" in n for n in r["notes"])


def test_hand_written_file_is_not_overwritten(make_ws, config_dir):
    (config_dir / "tables.d" / "orders.yaml").write_text("name: orders\nsource: SALES.ORDERS\ntarget: sales.orders\n")
    r = make_ws().write_table_config({"table": dict(ORDERS)})
    assert not r["ok"] and "maintained by hand" in r["errors"][0]


def test_run_needs_approval(make_ws):
    runner = FakeRunner()
    ws = make_ws(answers=["no, use row_compare: full for orders"], runner=runner)
    ws.write_table_config({"table": dict(ORDERS)})
    r = ws.run_migval({"tables": ["orders"]})
    assert not r["ok"] and r["user_feedback"] == "no, use row_compare: full for orders"
    assert runner.calls == []
    assert "+name: orders" in ws.prompts[0]           # the prompt shows the diff of this session


def test_run_rejects_unknown_names(make_ws):
    ws = make_ws()
    ws.write_table_config({"table": dict(ORDERS)})
    assert "unknown" in ws.run_migval({"tables": ["nope"]})["errors"][0]
    assert "unknown" in ws.run_migval({"tables": ["orders"], "checks": ["rm -rf"]})["errors"][0]
    assert ws.prompts == []                            # nothing was offered for approval


def test_run_and_read_report(make_ws, config_dir):
    runner = FakeRunner()
    ws = make_ws(runner=runner)
    ws.write_table_config({"table": dict(ORDERS)})
    r = ws.run_migval({"tables": ["orders"], "checks": ["row_count", "row_diff"]})
    assert r["ok"], r
    cmd, cwd = runner.calls[0]
    assert cmd[1:5] == ["-m", "migval.cli", "run", "-c"] and cmd[5].endswith("config/migval.yaml")
    assert cmd[6:] == ["-t", "orders", "--checks", "row_count,row_diff"]
    assert cwd == str(config_dir.parent)
    assert r["result"]["exit_code"] == 1 and r["result"]["tables"][0]["status"] == "FAIL"
    assert "details" not in str(r["result"]["tables"])  # only the summary goes to the model

    details = ws.read_report({"table": "orders", "check": "row_diff"})["result"]["details"]
    assert "12.55" not in details and "1 redacted" in details
    ws.send_values = True
    assert "12.55" in ws.read_report({"table": "orders", "check": "row_diff"})["result"]["details"]
    assert not ws.read_report({"table": "orders", "check": "nope"})["ok"]
