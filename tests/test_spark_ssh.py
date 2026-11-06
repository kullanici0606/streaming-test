from __future__ import annotations

import asyncio
import importlib.util
import shlex
import sys
import warnings
from unittest import mock

import pytest
import requests
from airflow.exceptions import AirflowException, TaskDeferred
from airflow.models import Connection

import spark_ssh
from spark_ssh import (
    DRIVER_ID_STATE_KEY,
    SSHSparkSubmitOperator,
    SparkDriverStatusTrigger,
    SparkRestClient,
    interpret_status,
)

DRIVER_ID = "driver-20261106101500-0003"
NEW_DRIVER_ID = "driver-20261106120000-0004"

SUBMIT_STDERR = (
    "INFO RestSubmissionClient: Submitting a request to launch an application in spark://m:6066.\n"
    f"INFO RestSubmissionClient: Submission successfully created as {DRIVER_ID}. Polling submission state...\n"
    '{\n  "action" : "CreateSubmissionResponse",\n'
    f'  "submissionId" : "{DRIVER_ID}",\n  "success" : true\n}}\n'
).encode()


# True on Airflow 3.3+, where the SDK mixin resumes from the task state store. Below that the
# common-compat stand-in (or our local stub) submits a new driver on every try.
DURABLE_SUPPORTED = spark_ssh.ResumableJobMixin.__module__.startswith("airflow.sdk")
requires_durable = pytest.mark.skipif(not DURABLE_SUPPORTED, reason="needs ResumableJobMixin from Airflow 3.3+")


def status(state: str | None, success: bool = True, **extra) -> dict:
    resp = {"action": "SubmissionStatusResponse", "success": success, "submissionId": DRIVER_ID, **extra}
    if state is not None:
        resp["driverState"] = state
    return resp


class FakeStateStore:
    """In-memory stand-in for context["task_state_store"]."""

    def __init__(self, data: dict | None = None):
        self.data = dict(data or {})

    def get(self, key, default=None):
        return self.data.get(key, default)

    def set(self, key, value, *, retention=None):
        self.data[key] = value

    def delete(self, key):
        self.data.pop(key, None)


def make_context(store: FakeStateStore | None = None) -> dict:
    context = {"ti": mock.MagicMock()}
    if store is not None:
        context["task_state_store"] = store
    return context


def make_operator(**kwargs) -> SSHSparkSubmitOperator:
    defaults = dict(
        task_id="spark_job",
        application="hdfs:///apps/job.jar",
        java_class="com.example.Job",
        name="my-job",
        master="spark://m1:6066,m2:6066",
        poll_interval=0,
    )
    return SSHSparkSubmitOperator(**{**defaults, **kwargs})


@pytest.fixture(autouse=True)
def no_sleep():
    with mock.patch.object(spark_ssh.time, "sleep"):
        yield


@pytest.fixture
def ssh_hook():
    """Patched SSHHook whose command execution returns a successful spark-submit."""
    with mock.patch.object(spark_ssh, "SSHHook") as hook_cls:
        hook = hook_cls.return_value
        hook.exec_ssh_client_command.return_value = (0, b"", SUBMIT_STDERR)
        yield hook


@pytest.fixture
def rest():
    """Patched SparkRestClient; set rest.status.side_effect / return_value per test."""
    with mock.patch.object(spark_ssh, "SparkRestClient") as client_cls:
        yield client_cls.return_value


def remote_argv(command: str) -> list[str]:
    """Undo the `bash -lc '<inner>'` wrapping and return the inner argv."""
    outer = shlex.split(command)
    assert outer[:2] == ["bash", "-lc"]
    return shlex.split(outer[2])


# ---------- interpret_status ----------


@pytest.mark.parametrize(
    ("resp", "expected"),
    [
        (status("FINISHED"), "success"),
        (status("FAILED"), "failed"),
        (status("KILLED"), "failed"),
        (status("ERROR"), "failed"),
        (status("SUBMITTED"), "running"),
        (status("RUNNING"), "running"),
        (status("RELAUNCHING"), "running"),
        (status("UNKNOWN"), "running"),
        (status("running"), "running"),
        (status("finished"), "success"),
        (status(None, success=False, message="Driver not found"), "not_found"),
        ({}, "not_found"),
    ],
)
def test_interpret_status(resp, expected):
    assert interpret_status(resp) == expected


# ---------- SparkRestClient ----------


@pytest.mark.parametrize(
    ("conn_kwargs", "expected_base"),
    [
        ({"host": "https://my.spark.cluster.local/"}, "https://my.spark.cluster.local"),
        ({"host": "my.spark.cluster.local"}, "https://my.spark.cluster.local"),
        ({"host": "spark-master", "schema": "http", "port": 6066}, "http://spark-master:6066"),
    ],
)
def test_rest_client_base_url(conn_kwargs, expected_base):
    conn = Connection(conn_id="spark_rest", conn_type="http", password="jwt", **conn_kwargs)
    with mock.patch.object(spark_ssh.BaseHook, "get_connection", return_value=conn):
        assert SparkRestClient("spark_rest").base_url == expected_base


def test_rest_client_requests():
    conn = Connection(
        conn_id="spark_rest",
        conn_type="http",
        host="https://my.spark.cluster.local",
        password="eyJhbGciOiJIUzI1NiJ9.e30.sig",
        extra='{"verify": "/etc/ca.pem", "timeout": 5}',
    )
    with (
        mock.patch.object(spark_ssh.BaseHook, "get_connection", return_value=conn),
        mock.patch.object(spark_ssh.requests, "request") as request,
    ):
        request.return_value.json.return_value = status("RUNNING")
        client = SparkRestClient("spark_rest")

        assert client.status(DRIVER_ID) == status("RUNNING")
        request.assert_called_with(
            "GET",
            f"https://my.spark.cluster.local/v1/submissions/status/{DRIVER_ID}",
            headers={"Authorization": "Bearer eyJhbGciOiJIUzI1NiJ9.e30.sig"},
            verify="/etc/ca.pem",
            timeout=5,
        )

        client.kill(DRIVER_ID)
        assert request.call_args.args == ("POST", f"https://my.spark.cluster.local/v1/submissions/kill/{DRIVER_ID}")
        assert request.call_args.kwargs["headers"] == {"Authorization": "Bearer eyJhbGciOiJIUzI1NiJ9.e30.sig"}
        assert request.return_value.raise_for_status.call_count == 2


def test_rest_client_defaults():
    conn = Connection(conn_id="spark_rest", conn_type="http", host="my.spark.cluster.local", password="jwt")
    with mock.patch.object(spark_ssh.BaseHook, "get_connection", return_value=conn):
        client = SparkRestClient("spark_rest")
    assert (client.verify, client.timeout) == (True, 30)


def test_rest_client_token_from_extra():
    conn = Connection(conn_id="spark_rest", conn_type="http", host="h", extra='{"token": "from-extra"}')
    with mock.patch.object(spark_ssh.BaseHook, "get_connection", return_value=conn):
        assert SparkRestClient("spark_rest").headers == {"Authorization": "Bearer from-extra"}


def test_rest_client_password_wins_over_extra_token():
    conn = Connection(conn_id="spark_rest", conn_type="http", host="h", password="pw", extra='{"token": "x"}')
    with mock.patch.object(spark_ssh.BaseHook, "get_connection", return_value=conn):
        assert SparkRestClient("spark_rest").headers == {"Authorization": "Bearer pw"}


def test_rest_client_requires_token():
    conn = Connection(conn_id="spark_rest", conn_type="http", host="h", login="user")
    with (
        mock.patch.object(spark_ssh.BaseHook, "get_connection", return_value=conn),
        pytest.raises(AirflowException, match="has no JWT"),
    ):
        SparkRestClient("spark_rest")


# ---------- build_command ----------


def test_build_command_full():
    op = make_operator(
        files="hdfs:///conf/app.conf",
        jars="hdfs:///libs/a.jar,hdfs:///libs/b.jar",
        packages="org.postgresql:postgresql:42.7.4",
        driver_memory="2g",
        driver_cores=1,
        executor_memory="4g",
        executor_cores=2,
        total_executor_cores=8,
        conf={"spark.sql.shuffle.partitions": 64, "spark.app.tag": "a b"},
        spark_submit_extra_args=["--verbose"],
        application_args=["--date", "2026-11-06", "it's quoted", 3],
    )

    assert remote_argv(op.build_command()) == [
        "spark-submit", "--master", "spark://m1:6066,m2:6066", "--deploy-mode", "cluster",
        "--class", "com.example.Job",
        "--name", "my-job",
        "--files", "hdfs:///conf/app.conf",
        "--jars", "hdfs:///libs/a.jar,hdfs:///libs/b.jar",
        "--packages", "org.postgresql:postgresql:42.7.4",
        "--driver-memory", "2g",
        "--driver-cores", "1",
        "--executor-memory", "4g",
        "--executor-cores", "2",
        "--total-executor-cores", "8",
        "--conf", "spark.sql.shuffle.partitions=64",
        "--conf", "spark.app.tag=a b",
        "--verbose",
        "hdfs:///apps/job.jar", "--date", "2026-11-06", "it's quoted", "3",
    ]  # fmt: skip


def test_build_command_minimal_omits_unset_options():
    op = make_operator(java_class=None, spark_submit_binary="/opt/spark/bin/spark-submit")
    assert remote_argv(op.build_command()) == [
        "/opt/spark/bin/spark-submit", "--master", "spark://m1:6066,m2:6066", "--deploy-mode", "cluster",
        "--name", "my-job", "hdfs:///apps/job.jar",
    ]  # fmt: skip


def test_build_command_env_vars_are_exported_and_quoted():
    op = make_operator(env_vars={"HADOOP_USER_NAME": "etl", "WEIRD": "a'b $c"})
    inner = shlex.split(op.build_command())[2]
    assert inner.startswith("export ")
    # Running the exports in a real shell would set exactly these values
    exports, _, rest = inner.partition("; ")
    assert shlex.split(exports) == ["export", "HADOOP_USER_NAME=etl", "WEIRD=a'b $c"]
    assert shlex.split(rest)[0] == "spark-submit"


def test_build_command_resists_shell_injection():
    op = make_operator(application_args=["; rm -rf / #", "$(whoami)"])
    assert remote_argv(op.build_command())[-2:] == ["; rm -rf / #", "$(whoami)"]


# ---------- submit ----------


def test_submit_parses_driver_id_from_stderr(ssh_hook):
    op = make_operator(ssh_conn_id="my_ssh", submit_timeout=42)
    assert op.submit() == DRIVER_ID

    spark_ssh.SSHHook.assert_called_once_with(ssh_conn_id="my_ssh")
    client = ssh_hook.get_conn.return_value.__enter__.return_value
    ssh_hook.exec_ssh_client_command.assert_called_once_with(
        client, op.build_command(), get_pty=False, environment=None, timeout=42
    )


def test_submit_parses_driver_id_from_stdout(ssh_hook):
    ssh_hook.exec_ssh_client_command.return_value = (0, f"Driver successfully submitted as {DRIVER_ID}".encode(), b"")
    assert make_operator().submit() == DRIVER_ID


def test_submit_fails_on_non_zero_exit(ssh_hook):
    ssh_hook.exec_ssh_client_command.return_value = (1, b"", b"Error: Missing application resource.")
    with pytest.raises(AirflowException, match="exited with status 1"):
        make_operator().submit()


def test_submit_fails_without_driver_id(ssh_hook):
    ssh_hook.exec_ssh_client_command.return_value = (0, b"some output", b"no id here")
    with pytest.raises(AirflowException, match="Could not find a driver ID"):
        make_operator().submit()


# ---------- execute: synchronous polling ----------


@requires_durable
def test_execute_success_stores_driver_id_before_polling(ssh_hook, rest):
    store = FakeStateStore()
    stored_during_poll = []

    def fake_status(driver_id):
        stored_during_poll.append(store.get(DRIVER_ID_STATE_KEY))
        return status("RUNNING") if len(stored_during_poll) < 3 else status("FINISHED")

    rest.status.side_effect = fake_status
    context = make_context(store)

    assert make_operator().execute(context) == DRIVER_ID

    ssh_hook.exec_ssh_client_command.assert_called_once()
    assert stored_during_poll == [DRIVER_ID] * 3  # persisted before polling started
    # Kept after success, as SparkSubmitOperator does: a cleared task reattaches instead of rerunning
    # (unless [state_store] clear_on_success is set)
    assert store.data == {DRIVER_ID_STATE_KEY: DRIVER_ID}
    context["ti"].xcom_push.assert_called_once_with(key="driver_id", value=DRIVER_ID)


@pytest.mark.parametrize("state", ["FAILED", "KILLED", "ERROR"])
@requires_durable
def test_execute_failure_keeps_driver_id(ssh_hook, rest, state):
    rest.status.return_value = status(state, message="java.lang.RuntimeException: boom")
    store = FakeStateStore()

    with pytest.raises(AirflowException, match=f"{DRIVER_ID} ended in {state}: java.lang.RuntimeException: boom"):
        make_operator().execute(make_context(store))

    # Kept so the retry can see the driver is dead and resubmit, rather than guess
    assert store.data == {DRIVER_ID_STATE_KEY: DRIVER_ID}


def test_poll_tolerates_transient_errors(ssh_hook, rest):
    rest.status.side_effect = [
        requests.ConnectionError("lb down"),
        status(None, success=False),
        status("RUNNING"),
        requests.Timeout("slow"),
        status("FINISHED"),
    ]
    assert make_operator(max_poll_failures=3).execute(make_context()) == DRIVER_ID
    assert rest.status.call_count == 5


def test_poll_gives_up_after_consecutive_failures(ssh_hook, rest):
    rest.status.side_effect = [status("RUNNING"), *[status(None, success=False)] * 3]
    with pytest.raises(AirflowException, match=f"Could not get status for {DRIVER_ID}"):
        make_operator(max_poll_failures=3).execute(make_context())
    assert rest.status.call_count == 4


def test_poll_sleeps_between_polls(ssh_hook, rest):
    rest.status.side_effect = [status("RUNNING"), status("RUNNING"), status("FINISHED")]
    make_operator(poll_interval=15).execute(make_context())
    assert spark_ssh.time.sleep.call_args_list == [mock.call(15)] * 2


# ---------- execute: retries and the task state store ----------


@pytest.mark.parametrize("state", ["SUBMITTED", "RUNNING", "RELAUNCHING", "UNKNOWN"])
@requires_durable
def test_retry_reattaches_to_running_driver(ssh_hook, rest, state):
    store = FakeStateStore({DRIVER_ID_STATE_KEY: DRIVER_ID})
    rest.status.side_effect = [status(state), status("RUNNING"), status("FINISHED")]
    context = make_context(store)

    assert make_operator().execute(context) == DRIVER_ID

    ssh_hook.exec_ssh_client_command.assert_not_called()
    rest.status.assert_called_with(DRIVER_ID)
    context["ti"].xcom_push.assert_called_once_with(key="driver_id", value=DRIVER_ID)
    assert store.data == {DRIVER_ID_STATE_KEY: DRIVER_ID}


@requires_durable
def test_retry_after_driver_already_finished_does_not_resubmit(ssh_hook, rest):
    store = FakeStateStore({DRIVER_ID_STATE_KEY: DRIVER_ID})
    rest.status.return_value = status("FINISHED")

    assert make_operator().execute(make_context(store)) == DRIVER_ID
    ssh_hook.exec_ssh_client_command.assert_not_called()
    rest.status.assert_called_once_with(DRIVER_ID)  # status checked once, no polling


@pytest.mark.parametrize("old", [status("FAILED"), status("KILLED"), status(None, success=False)])
@requires_durable
def test_retry_resubmits_when_previous_driver_is_dead_or_unknown(ssh_hook, rest, old):
    store = FakeStateStore({DRIVER_ID_STATE_KEY: DRIVER_ID})
    ssh_hook.exec_ssh_client_command.return_value = (0, b"", f"created as {NEW_DRIVER_ID}".encode())
    stored_during_poll = []

    def fake_status(driver_id):
        if driver_id == DRIVER_ID:
            return old
        stored_during_poll.append(store.get(DRIVER_ID_STATE_KEY))
        return status("FINISHED")

    rest.status.side_effect = fake_status

    assert make_operator().execute(make_context(store)) == NEW_DRIVER_ID
    ssh_hook.exec_ssh_client_command.assert_called_once()
    assert stored_during_poll == [NEW_DRIVER_ID]


@requires_durable
def test_retry_fails_without_resubmitting_when_status_unreachable(ssh_hook, rest):
    store = FakeStateStore({DRIVER_ID_STATE_KEY: DRIVER_ID})
    rest.status.side_effect = requests.ConnectionError("lb down")

    with pytest.raises(requests.ConnectionError):
        make_operator().execute(make_context(store))

    ssh_hook.exec_ssh_client_command.assert_not_called()
    assert store.data == {DRIVER_ID_STATE_KEY: DRIVER_ID}


def test_durable_false_ignores_state_store(ssh_hook, rest):
    store = FakeStateStore({DRIVER_ID_STATE_KEY: "driver-00000000000000-0001"})
    rest.status.return_value = status("FINISHED")

    assert make_operator(durable=False).execute(make_context(store)) == DRIVER_ID

    ssh_hook.exec_ssh_client_command.assert_called_once()
    rest.status.assert_called_once_with(DRIVER_ID)  # never looked up the stored ID


def test_works_without_state_store(ssh_hook, rest):
    """Airflow < 3.3 has no task_state_store in the context."""
    rest.status.return_value = status("FINISHED")
    assert make_operator().execute(make_context(store=None)) == DRIVER_ID
    ssh_hook.exec_ssh_client_command.assert_called_once()


@requires_durable
def test_uses_sdk_mixin_when_available():
    from airflow import sdk

    assert issubclass(SSHSparkSubmitOperator, sdk.ResumableJobMixin)
    assert SSHSparkSubmitOperator.external_id_key == DRIVER_ID_STATE_KEY


@pytest.mark.skipif(DURABLE_SUPPORTED, reason="Airflow < 3.3 behaviour")
def test_below_3_3_submits_every_try(ssh_hook, rest):
    """Airflow 3.2 with a recent common-compat: its stand-in mixin never resumes."""
    assert spark_ssh.ResumableJobMixin.__module__ == "airflow.providers.common.compat._resumable_job_mixin"
    store = FakeStateStore({DRIVER_ID_STATE_KEY: "driver-00000000000000-0001"})
    rest.status.return_value = status("FINISHED")

    assert make_operator().execute(make_context(store)) == DRIVER_ID

    ssh_hook.exec_ssh_client_command.assert_called_once()
    rest.status.assert_called_once_with(DRIVER_ID)
    assert store.data == {DRIVER_ID_STATE_KEY: "driver-00000000000000-0001"}

# ---------- fallback when common-compat has no ResumableJobMixin ----------


@pytest.fixture
def fallback_module():
    """A separate copy of spark_ssh imported as if common-compat did not provide ResumableJobMixin."""
    with mock.patch.dict(sys.modules, {"airflow.providers.common.compat.sdk": None}):  # import -> ImportError
        spec = importlib.util.spec_from_file_location("spark_ssh_fallback", spark_ssh.__file__)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    with mock.patch.object(module.time, "sleep"):
        yield module


def test_fallback_uses_local_stub(fallback_module):
    mixin = fallback_module.ResumableJobMixin
    assert mixin.__module__ == "spark_ssh_fallback"
    assert issubclass(fallback_module.SSHSparkSubmitOperator, mixin)


def test_fallback_submits_every_try_and_ignores_store(fallback_module):
    store = FakeStateStore({DRIVER_ID_STATE_KEY: "driver-00000000000000-0001"})
    with (
        mock.patch.object(fallback_module, "SSHHook") as hook_cls,
        mock.patch.object(fallback_module, "SparkRestClient") as client_cls,
    ):
        hook_cls.return_value.exec_ssh_client_command.return_value = (0, b"", SUBMIT_STDERR)
        client_cls.return_value.status.return_value = status("FINISHED")
        with warnings.catch_warnings():
            warnings.simplefilter("error")  # default durable must not warn
            op = fallback_module.SSHSparkSubmitOperator(
                task_id="t", application="hdfs:///apps/job.jar", poll_interval=0
            )

        assert op.durable is False
        assert op.execute(make_context(store)) == DRIVER_ID

    hook_cls.return_value.exec_ssh_client_command.assert_called_once()
    client_cls.return_value.status.assert_called_once_with(DRIVER_ID)
    assert store.data == {DRIVER_ID_STATE_KEY: "driver-00000000000000-0001"}  # untouched


def test_fallback_warns_on_explicit_durable(fallback_module):
    with pytest.warns(UserWarning, match="`durable` has no effect"):
        op = fallback_module.SSHSparkSubmitOperator(task_id="t", application="a.jar", durable=True)
    assert op.durable is False


# ---------- deferrable ----------


def test_deferrable_defers_with_trigger(ssh_hook, rest):
    store = FakeStateStore()
    op = make_operator(deferrable=True, spark_rest_conn_id="rest", poll_interval=7, max_poll_failures=2)

    with pytest.raises(TaskDeferred) as exc:
        op.execute(make_context(store))

    trigger = exc.value.trigger
    assert isinstance(trigger, SparkDriverStatusTrigger)
    assert exc.value.method_name == "execute_complete"
    assert trigger.serialize()[1] == {
        "driver_id": DRIVER_ID,
        "rest_conn_id": "rest",
        "poll_interval": 7,
        "max_poll_failures": 2,
    }
    rest.status.assert_not_called()  # the triggerer does the polling
    assert store.data == ({DRIVER_ID_STATE_KEY: DRIVER_ID} if DURABLE_SUPPORTED else {})


@requires_durable
def test_deferrable_retry_reattaches_and_defers(ssh_hook, rest):
    store = FakeStateStore({DRIVER_ID_STATE_KEY: DRIVER_ID})
    rest.status.return_value = status("RUNNING")

    with pytest.raises(TaskDeferred) as exc:
        make_operator(deferrable=True).execute(make_context(store))

    assert exc.value.trigger.driver_id == DRIVER_ID
    ssh_hook.exec_ssh_client_command.assert_not_called()


def test_execute_complete_success():
    store = FakeStateStore({DRIVER_ID_STATE_KEY: DRIVER_ID})
    event = {"status": "success", "driver_id": DRIVER_ID, "response": status("FINISHED")}

    assert make_operator().execute_complete(make_context(store), event) == DRIVER_ID
    assert store.data == {DRIVER_ID_STATE_KEY: DRIVER_ID}


def test_execute_complete_failure_raises_and_keeps_driver_id():
    store = FakeStateStore({DRIVER_ID_STATE_KEY: DRIVER_ID})
    event = {"status": "failed", "driver_id": DRIVER_ID, "response": status("FAILED", message="boom")}

    with pytest.raises(AirflowException, match=f"{DRIVER_ID} ended in FAILED: boom"):
        make_operator().execute_complete(make_context(store), event)
    assert store.data == {DRIVER_ID_STATE_KEY: DRIVER_ID}


# ---------- on_kill ----------


def test_on_kill_kills_submitted_driver(ssh_hook, rest):
    op = make_operator()
    rest.status.return_value = status("FINISHED")
    op.execute(make_context())

    op.on_kill()
    rest.kill.assert_called_once_with(DRIVER_ID)


def test_on_kill_before_submit_does_nothing(rest):
    make_operator().on_kill()
    rest.kill.assert_not_called()


def test_on_kill_swallows_errors(ssh_hook, rest):
    op = make_operator()
    rest.status.return_value = status("FINISHED")
    op.execute(make_context())
    rest.kill.side_effect = requests.ConnectionError("lb down")

    op.on_kill()  # does not raise


# ---------- trigger ----------


def collect_events(trigger: SparkDriverStatusTrigger) -> list:
    async def run():
        return [event async for event in trigger.run()]

    with mock.patch.object(spark_ssh.asyncio, "sleep", mock.AsyncMock()):
        return asyncio.run(run())


def test_trigger_serialize_roundtrip():
    trigger = SparkDriverStatusTrigger(DRIVER_ID, "rest", poll_interval=5, max_poll_failures=3)
    classpath, kwargs = trigger.serialize()
    assert classpath == "spark_ssh.SparkDriverStatusTrigger"
    assert SparkDriverStatusTrigger(**kwargs).serialize() == (classpath, kwargs)


@pytest.mark.parametrize(("final", "outcome"), [("FINISHED", "success"), ("FAILED", "failed"), ("KILLED", "failed")])
def test_trigger_emits_terminal_state(rest, final, outcome):
    rest.status.side_effect = [status("SUBMITTED"), status("RUNNING"), status(final)]

    events = collect_events(SparkDriverStatusTrigger(DRIVER_ID, "rest", poll_interval=0))

    assert [e.payload for e in events] == [{"status": outcome, "driver_id": DRIVER_ID, "response": status(final)}]
    rest.status.assert_called_with(DRIVER_ID)


def test_trigger_tolerates_transient_errors(rest):
    rest.status.side_effect = [requests.ConnectionError("x"), status(None, success=False), status("FINISHED")]

    events = collect_events(SparkDriverStatusTrigger(DRIVER_ID, "rest", poll_interval=0, max_poll_failures=3))

    assert events[0].payload["status"] == "success"


def test_trigger_fails_after_consecutive_failures(rest):
    rest.status.side_effect = [status(None, success=False), status("RUNNING"), *[requests.ConnectionError("x")] * 2]

    events = collect_events(SparkDriverStatusTrigger(DRIVER_ID, "rest", poll_interval=0, max_poll_failures=2))

    assert len(events) == 1
    assert events[0].payload["status"] == "failed"
    assert "ConnectionError" in events[0].payload["response"]["message"]
    assert rest.status.call_count == 4
