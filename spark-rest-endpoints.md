# Apache Spark REST and HTTP Endpoints

Source: shallow clone of `apache/spark` `master`, commit `6d020ca` (2026-10-06).
Older releases have fewer endpoints; see the "Since" column.

**Load-balancer split:** routing by URL works. Every submission endpoint on port 6066
starts with `/v1/submissions/`, and no route on the master UI (8080) starts with `/v1`.
The monitoring REST API that does use `/v1` lives at `/api/v1/...`, and it runs on the
driver UI (4040) and History Server (18080), not on the master UI.

```
/v1/submissions/*  -> master:6066
/*                 -> master:8080
```

## 1. Master REST submission API (port 6066)

The routes are registered in
`core/src/main/scala/org/apache/spark/deploy/rest/RestSubmissionServer.scala:73-83`.
The prefix is `/${PROTOCOL_VERSION}/submissions`, and `PROTOCOL_VERSION = "v1"`
(`RestSubmissionClient.scala:535`).

| Path | Method | Purpose | Since |
|---|---|---|---|
| `/v1/submissions/create` | POST | Submit a driver (cluster mode) | 1.3.0 |
| `/v1/submissions/kill/<submissionId>` | POST | Kill one driver | 1.3.0 |
| `/v1/submissions/status/<submissionId>` | GET | Driver status | 1.3.0 |
| `/v1/submissions/killall` | POST | Kill all running drivers | 4.0.0 |
| `/v1/submissions/clear` | POST | Clear completed drivers and apps | 4.0.0 |
| `/v1/submissions/readyz` | GET | Readiness check; returns success only on the active master, so you can use it as the LB health check | 4.0.0 (missing from the docs table) |
| `/v1/submissions/hold/<appId>` | POST | Hold a running app | 4.4.0 |
| `/v1/submissions/resume/<appId>` | POST | Resume a held app | 4.4.0 |
| `/*` (anything else) | any | `ErrorServlet` returns a JSON error. An unknown version returns status 468. | |

It's off by default (`spark.master.rest.enabled`) and does no ACL checks. Don't expose it
publicly without auth or IP restrictions in front of it (`spark.master.rest.filters` can
add servlet filters).

## 2. Master web UI (port 8080)

The routes are in `deploy/master/ui/MasterWebUI.scala:56-113` and `Master.scala:176-177`.
Every page also gets a `<page>/json` twin (`ui/WebUI.scala:93-100`).

- **Pages:** `/`, `/json`, `/app`, `/app/json`, `/logPage`, `/logPage/json`,
  `/Environment`, `/environment`, `/static/*`, plus the render-log handler.
- **Actions (all POST):**
  - `/app/kill` and `/driver/kill` need `spark.ui.killEnabled` and a CSRF token.
  - `/app/hold` and `/app/resume` need the hold setting to be enabled and a CSRF token.
  - `/workers/kill?host=...` needs decommissioning enabled and is limited by
    `spark.master.ui.decommission.allow.mode`.
- **Metrics:** `/metrics/master/json`, `/metrics/applications/json`, and their
  `/prometheus` equivalents if the Prometheus servlet is configured.
- **Reverse proxy:** `/proxy/<workerId|appId>/*`, only when `spark.ui.reverseProxy=true`.

The worker UI (8081) serves `/`, `/json`, `/logPage`, `/log`, `/static/*` and
`/metrics/json`.

## 3. Monitoring REST API at `/api/v1` (driver UI 4040 and History Server 18080)

This is JAX-RS, mounted at `/api` in `status/api/v1/ApiRootResource.scala:43-66`.
All endpoints are GET.

- `/api/v1/version`
- `/api/v1/applications`
- `/api/v1/applications/{appId}` and `/{appId}/{attemptId}`. Everything under `{appId}`
  below also works under `{appId}/{attemptId}`.
- **Jobs:** `/jobs`, `/jobs/{jobId}`
- **Stages:** `/stages`, `/stages/{id}`, `/stages/{id}/{attempt}`, plus `/taskSummary`,
  `/taskList` and `/taskTable` under a stage attempt
- **Executors:** `/executors`, `/allexecutors`, `/executors/{execId}/threads`, `/threads`,
  `/allmiscellaneousprocess`
- **Other:** `/holdstatus`, `/storage/rdd`, `/storage/rdd/{rddId}`, `/environment`,
  `/logs` (a zip of the event logs)
- **SQL module:** `/sql`, `/sql/{executionId}`, `/sql/sqlTable`
- **Streaming module:** `/streaming/statistics`, `/receivers`, `/receivers/{streamId}`,
  `/batches`, `/batches/{id}`, `/batches/{id}/operations`,
  `/batches/{id}/operations/{opId}`
- **Spark Connect:** `/connect/sessions`, `/connect/sessions/{id}`, `/connect/operations`,
  `/connect/operations/detail`. These come from the docs; that module's source wasn't checked.

The driver UI also has:

- `/metrics/executors/prometheus`, when `spark.ui.prometheus.enabled` is set.
- Action endpoints `/jobs/job/kill`, `/stages/stage/kill`, `/jobs/hold` and
  `/jobs/resume`, which need a CSRF token (`ui/SparkUI.scala:120-145`).

## Documentation

- **Submission API (6066):** `docs/spark-standalone.md` → "REST API" —
  <https://spark.apache.org/docs/latest/spark-standalone.html#rest-api>.
  Its table covers everything except `readyz`, and it has `curl` examples for `create`,
  `hold` and `resume`.
- **Monitoring API (`/api/v1`):** `docs/monitoring.md` → "REST API" and
  "API Versioning Policy" — <https://spark.apache.org/docs/latest/monitoring.html#rest-api>.
- **Metrics servlet paths:** `docs/monitoring.md` → "Metrics" —
  <https://spark.apache.org/docs/latest/monitoring.html#metrics>.
- **Master UI actions:** `/app/kill` and the other form actions have no reference docs.
  `/workers/kill` is covered in the decommissioning settings in `spark-standalone.md`.
