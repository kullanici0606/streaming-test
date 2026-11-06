"""
Submit Spark jobs to a standalone cluster over SSH and track them via the Spark REST API.

- Submission: runs `spark-submit --deploy-mode cluster` on a cluster node over SSH, so the
  Airflow image needs no Java/PySpark, and the node's spark-defaults.conf / spark-env.sh apply.
- Tracking: parses the driver ID from spark-submit output and polls
  GET  {base_url}/v1/submissions/status/<driver-id>
- Cancelling: on task kill, POST {base_url}/v1/submissions/kill/<driver-id>

Place this file in $AIRFLOW_HOME/plugins so both the workers and the triggerer can import it
(the triggerer needs it when deferrable=True).
"""
from __future__ import annotations

import asyncio
import re
import shlex
import time
import warnings
from typing import Any, AsyncIterator, Sequence

import requests
from airflow.exceptions import AirflowException
from airflow.sdk import BaseHook
from airflow.models import BaseOperator
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.triggers.base import BaseTrigger, TriggerEvent

try:
    # Same import as SparkSubmitOperator: the SDK mixin on Airflow 3.3+, otherwise common-compat's stand-in.
    from airflow.providers.common.compat.sdk import ResumableJobMixin
except ImportError:
    # common-compat too old to know about ResumableJobMixin. Mirror its stand-in: without a
    # task_state_store there is nothing to resume from, so every try submits a new job.
    _DURABLE_UNSET: Any = object()

    class ResumableJobMixin:  # type: ignore[no-redef]
        external_id_key: str = "remote_job_id"

        def __init__(self, *, durable: bool = _DURABLE_UNSET, **kwargs: Any) -> None:
            if durable is not _DURABLE_UNSET:
                warnings.warn("`durable` has no effect on Airflow versions below 3.3.", UserWarning, stacklevel=2)
            super().__init__(**kwargs)
            self.durable = False

        def execute_resumable(self, context) -> Any:
            external_id = self.submit_job(context)
            self.poll_until_complete(external_id, context)
            return self.get_job_result(external_id, context)


# The same pattern SparkSubmitHook uses for standalone cluster mode, e.g. driver-20261106101500-0003
DRIVER_ID_RE = re.compile(r"(driver-\d+-\d+)")
# Task state store key (Airflow 3.3+) that lets a retry reattach to the running driver.
# Renaming it breaks in-flight retries, which would look under the new key and resubmit.
DRIVER_ID_STATE_KEY = "spark_driver_id"

# Standalone DriverState values
SUCCESS_STATES = {"FINISHED"}  # the driver exited with code 0
FAILURE_STATES = {"FAILED", "KILLED", "ERROR"}  # FAILED means a non-zero exit code
ACTIVE_STATES = {"SUBMITTED", "RUNNING", "RELAUNCHING", "UNKNOWN"}  # keep polling / reattach on retry
NOT_FOUND_STATE = "NOT_FOUND"  # our marker for a driver the master does not know


class SparkRestClient:
    """A small client for the standalone master's REST submission gateway.

    Takes an Airflow HTTP connection. Host can be "my.spark.cluster.local" (schema=https) or
    "https://my.spark.cluster.local". Optional extras: {"verify": false | "/path/ca.pem", "timeout": 30}

    Authenticates with a JWT sent as "Authorization: Bearer <token>". Put the token in the
    connection's Password field (masked in the UI and logs), or in the "token" extra.
    """

    def __init__(self, conn_id: str):
        conn = BaseHook.get_connection(conn_id)
        extra = conn.extra_dejson
        host = (conn.host or "").rstrip("/")
        if host.startswith(("http://", "https://")):
            self.base_url = host
        else:
            port = f":{conn.port}" if conn.port else ""
            self.base_url = f"{conn.schema or 'https'}://{host}{port}"
        self.verify = extra.get("verify", True)
        self.timeout = extra.get("timeout", 30)
        token = conn.password or extra.get("token")
        if not token:
            raise AirflowException(f"Connection {conn_id!r} has no JWT; set its password or the 'token' extra")
        self.headers = {"Authorization": f"Bearer {token}"}

    def _request(self, method: str, path: str) -> dict:
        resp = requests.request(
            method, f"{self.base_url}{path}", headers=self.headers, verify=self.verify, timeout=self.timeout
        )
        resp.raise_for_status()
        return resp.json()

    def status(self, driver_id: str) -> dict:
        return self._request("GET", f"/v1/submissions/status/{driver_id}")

    def kill(self, driver_id: str) -> dict:
        return self._request("POST", f"/v1/submissions/kill/{driver_id}")


def interpret_status(resp: dict) -> str:
    """Map a status response to 'success', 'failed', 'running' or 'not_found'."""
    # The gateway answers HTTP 200 with success=false when the master does not know the driver
    # (for example after a master failover without recovery, or a misrouted load balancer request).
    if not resp.get("success", False):
        return "not_found"
    state = (resp.get("driverState") or "").upper()
    if state in SUCCESS_STATES:
        return "success"
    if state in FAILURE_STATES:
        return "failed"
    return "running"


class SparkDriverStatusTrigger(BaseTrigger):
    """Polls the REST API from the triggerer so a worker slot is not held while the job runs."""

    def __init__(self, driver_id: str, rest_conn_id: str, poll_interval: float = 30, max_poll_failures: int = 5):
        super().__init__()
        self.driver_id = driver_id
        self.rest_conn_id = rest_conn_id
        self.poll_interval = poll_interval
        self.max_poll_failures = max_poll_failures

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            "spark_ssh.SparkDriverStatusTrigger",
            {
                "driver_id": self.driver_id,
                "rest_conn_id": self.rest_conn_id,
                "poll_interval": self.poll_interval,
                "max_poll_failures": self.max_poll_failures,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        # The sync client runs in a thread so the triggerer's event loop is never blocked.
        client = await asyncio.to_thread(SparkRestClient, self.rest_conn_id)
        failures = 0
        while True:
            try:
                resp = await asyncio.to_thread(client.status, self.driver_id)
                outcome = interpret_status(resp)
            except Exception as e:  # network or LB errors are treated as transient
                resp, outcome = {"message": repr(e)}, "error"

            if outcome in ("success", "failed"):
                yield TriggerEvent({"status": outcome, "driver_id": self.driver_id, "response": resp})
                return
            if outcome in ("not_found", "error"):
                failures += 1
                if failures >= self.max_poll_failures:
                    yield TriggerEvent({"status": "failed", "driver_id": self.driver_id, "response": resp})
                    return
            else:
                failures = 0
            await asyncio.sleep(self.poll_interval)


class SSHSparkSubmitOperator(ResumableJobMixin, BaseOperator):
    """Roughly matches SparkSubmitOperator's interface, but submits over SSH and polls over REST.

    Like SparkSubmitOperator it uses ResumableJobMixin: with ``durable=True`` (the default) on
    Airflow 3.3+, the driver ID goes to the task state store right after submission, and a retry
    reattaches to that driver if it is still active or already FINISHED instead of submitting
    another one. Below Airflow 3.3 every try submits a new driver.

    :param application: a JAR or file path that every worker can read (HDFS/S3/shared FS, or the
        same local path on every worker), because the driver runs on a worker in cluster mode.
    :param master: the REST submission gateway, e.g. spark://master:6066 (or spark://m1:6066,m2:6066 for HA).
    """

    template_fields: Sequence[str] = (
        "application", "application_args", "conf", "name", "java_class",
        "files", "py_files", "jars", "packages", "env_vars", "spark_submit_extra_args",
    )
    ui_color = "#FF9933"
    external_id_key = DRIVER_ID_STATE_KEY

    def __init__(
        self,
        *,
        application: str,
        ssh_conn_id: str = "spark_ssh",
        spark_rest_conn_id: str = "spark_rest",
        master: str = "spark://spark-master:6066",
        java_class: str | None = None,
        name: str = "airflow-{{ dag.dag_id }}-{{ task.task_id }}",
        conf: dict[str, Any] | None = None,
        files: str | None = None,
        py_files: str | None = None,
        jars: str | None = None,
        packages: str | None = None,
        driver_memory: str | None = None,
        driver_cores: int | None = None,
        executor_memory: str | None = None,
        executor_cores: int | None = None,
        total_executor_cores: int | None = None,
        application_args: list[Any] | None = None,
        spark_submit_extra_args: list[str] | None = None,
        spark_submit_binary: str = "spark-submit",
        env_vars: dict[str, str] | None = None,
        submit_timeout: int = 300,
        poll_interval: float = 30,
        max_poll_failures: int = 5,
        deferrable: bool = False,
        **kwargs,  # includes durable, handled by ResumableJobMixin
    ):
        super().__init__(**kwargs)
        self.application = application
        self.ssh_conn_id = ssh_conn_id
        self.spark_rest_conn_id = spark_rest_conn_id
        self.master = master
        self.java_class = java_class
        self.name = name
        self.conf = conf
        self.files = files
        self.py_files = py_files
        self.jars = jars
        self.packages = packages
        self.driver_memory = driver_memory
        self.driver_cores = driver_cores
        self.executor_memory = executor_memory
        self.executor_cores = executor_cores
        self.total_executor_cores = total_executor_cores
        self.application_args = application_args
        self.spark_submit_extra_args = spark_submit_extra_args
        self.spark_submit_binary = spark_submit_binary
        self.env_vars = env_vars
        self.submit_timeout = submit_timeout
        self.poll_interval = poll_interval
        self.max_poll_failures = max_poll_failures
        self.deferrable = deferrable
        self._driver_id: str | None = None

    # ---------- command building ----------

    def build_command(self) -> str:
        cmd: list[str] = [self.spark_submit_binary, "--master", self.master, "--deploy-mode", "cluster"]
        options = {
            "--class": self.java_class,
            "--name": self.name,
            "--files": self.files,
            "--py-files": self.py_files,
            "--jars": self.jars,
            "--packages": self.packages,
            "--driver-memory": self.driver_memory,
            "--driver-cores": self.driver_cores,
            "--executor-memory": self.executor_memory,
            "--executor-cores": self.executor_cores,
            "--total-executor-cores": self.total_executor_cores,
        }
        for flag, value in options.items():
            if value is not None:
                cmd += [flag, str(value)]
        # Only job-specific overrides go here; everything else comes from the node's spark-defaults.conf.
        for key, value in (self.conf or {}).items():
            cmd += ["--conf", f"{key}={value}"]
        cmd += list(self.spark_submit_extra_args or [])
        cmd += [self.application, *(str(a) for a in self.application_args or [])]

        inner = " ".join(shlex.quote(c) for c in cmd)
        if self.env_vars:
            exports = " ".join(f"{k}={shlex.quote(str(v))}" for k, v in self.env_vars.items())
            inner = f"export {exports}; {inner}"
        # A login shell picks up SPARK_HOME, PATH and JAVA_HOME from the remote user's profile.
        return f"bash -lc {shlex.quote(inner)}"

    # ---------- execution ----------

    def submit(self) -> str:
        command = self.build_command()
        self.log.info("Submitting over SSH: %s", command)
        hook = SSHHook(ssh_conn_id=self.ssh_conn_id)
        with hook.get_conn() as client:
            exit_status, stdout, stderr = hook.exec_ssh_client_command(
                client, command, get_pty=False, environment=None, timeout=self.submit_timeout
            )
        # spark-submit writes its log4j output, including the driver ID, to stderr
        output = (stdout + stderr).decode("utf-8", errors="replace")
        for line in output.splitlines():
            self.log.info("[spark-submit] %s", line)
        if exit_status != 0:
            raise AirflowException(f"spark-submit exited with status {exit_status}")
        match = DRIVER_ID_RE.search(output)
        if not match:
            raise AirflowException("Could not find a driver ID in spark-submit output (is deploy-mode cluster?)")
        self.log.info("Submitted driver %s", match.group(1))
        return match.group(1)

    def execute(self, context) -> str:
        return self.execute_resumable(context)

    # ---------- ResumableJobMixin hooks ----------

    def submit_job(self, context) -> str:
        return self.submit()

    def get_job_status(self, external_id, context) -> str:
        # Called on retry to decide between reattaching and resubmitting. Errors propagate on
        # purpose: if we cannot tell whether the old driver is alive, failing this try is safer
        # than submitting a duplicate job.
        resp = SparkRestClient(self.spark_rest_conn_id).status(external_id)
        if not resp.get("success", False):
            return NOT_FOUND_STATE  # unknown driver: neither active nor succeeded, so resubmit
        return (resp.get("driverState") or "").upper()

    def is_job_active(self, status: str) -> bool:
        return status in ACTIVE_STATES

    def is_job_succeeded(self, status: str) -> bool:
        return status in SUCCESS_STATES

    def get_job_result(self, external_id, context) -> str:
        return external_id

    def poll_until_complete(self, external_id, context) -> str:
        self._driver_id = external_id
        context["ti"].xcom_push(key="driver_id", value=external_id)

        if self.deferrable:
            self.defer(
                trigger=SparkDriverStatusTrigger(
                    driver_id=self._driver_id,
                    rest_conn_id=self.spark_rest_conn_id,
                    poll_interval=self.poll_interval,
                    max_poll_failures=self.max_poll_failures,
                ),
                method_name="execute_complete",
            )

        self._poll(self._driver_id)
        # The mixin returns this as the task result when it reattaches to a running driver
        return self._driver_id

    def _poll(self, driver_id: str) -> None:
        client = SparkRestClient(self.spark_rest_conn_id)
        failures = 0
        last_state = None
        while True:
            try:
                resp = client.status(driver_id)
                outcome = interpret_status(resp)
            except requests.RequestException as e:
                self.log.warning("Status request failed: %s", e)
                resp, outcome = {}, "error"

            state = resp.get("driverState")
            if state != last_state:
                self.log.info("Driver %s state: %s (worker: %s)", driver_id, state, resp.get("workerHostPort"))
                last_state = state

            if outcome == "success":
                return
            if outcome == "failed":
                raise AirflowException(f"Driver {driver_id} ended in {state}: {resp.get('message', '')}")
            if outcome in ("not_found", "error"):
                failures += 1
                if failures >= self.max_poll_failures:
                    raise AirflowException(f"Could not get status for {driver_id}: {resp or 'no response'}")
            else:
                failures = 0
            time.sleep(self.poll_interval)

    def execute_complete(self, context, event: dict) -> str:
        resp = event.get("response") or {}
        if event["status"] != "success":
            raise AirflowException(
                f"Driver {event['driver_id']} ended in {resp.get('driverState')}: {resp.get('message', '')}"
            )
        self.log.info("Driver %s finished", event["driver_id"])
        return event["driver_id"]

    def on_kill(self) -> None:
        # Note: this does not run while the task is deferred; see the README notes.
        if self._driver_id:
            self.log.info("Killing driver %s", self._driver_id)
            try:
                self.log.info("Kill response: %s", SparkRestClient(self.spark_rest_conn_id).kill(self._driver_id))
            except Exception:
                self.log.exception("Failed to kill driver %s", self._driver_id)
