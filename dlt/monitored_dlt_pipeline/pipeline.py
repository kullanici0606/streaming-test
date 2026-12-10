"""Sample monitored dlt pipeline: a synthetic 'shop' source loaded into Postgres.

    python pipeline.py                               # normal incremental run
    python pipeline.py --simulate schema-drift       # new column -> schema-change alert
    python pipeline.py --simulate contract-violation # frozen schema broken -> run fails
    python pipeline.py --simulate source-error       # API-style exception -> run fails

The data is generated offline. Every run, failed or not, is recorded in dlt_ops.pipeline_runs.
"""

from __future__ import annotations

import argparse
import random
import sys
from datetime import datetime, timedelta, timezone

import dlt
from dlt.pipeline.exceptions import PipelineStepFailed

from dlt_ops import OpsTraceCollector

SIMULATIONS = ("schema-drift", "contract-violation", "source-error")


@dlt.source(name="shop")
def shop_source(simulate: str | None = None):
    @dlt.resource(primary_key="id", write_disposition="merge")
    def orders(updated_at=dlt.sources.incremental("updated_at", initial_value="2026-01-01T00:00:00+00:00")):
        # Pretend this is a paginated API: each run returns orders newer than the cursor.
        start = datetime.fromisoformat(updated_at.last_value)
        now = datetime.now(timezone.utc)
        rng = random.Random(int(now.timestamp()))
        for page in range(3):
            if simulate == "source-error" and page == 1:
                raise ConnectionError("upstream API returned HTTP 503 on page 2")
            batch = []
            for i in range(200):
                ts = start + (now - start) * rng.random()
                row = {
                    "id": rng.randint(1, 50_000),
                    "customer_id": rng.randint(1, 500),
                    "amount": round(rng.uniform(5, 500), 2),
                    "status": rng.choice(["new", "paid", "shipped", "refunded"]),
                    "updated_at": ts.isoformat(),
                }
                if simulate == "schema-drift":
                    row["discount_code"] = rng.choice([None, "BLACKFRIDAY", "WELCOME10"])
                batch.append(row)
            yield batch  # yield pages, not single rows: far less overhead

    # Frozen columns: an unexpected field fails the run instead of silently changing the table.
    @dlt.resource(primary_key="id", write_disposition="merge", schema_contract={"columns": "freeze"})
    def customers():
        for cid in range(1, 501):
            row = {"id": cid, "name": f"customer_{cid}", "country": random.choice(["TR", "DE", "NL", "US"])}
            if simulate == "contract-violation" and cid == 42:
                row["ssn"] = "should-never-be-loaded"
            yield row

    return orders, customers


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--simulate", choices=SIMULATIONS)
    args = parser.parse_args()

    pipeline = dlt.pipeline(
        pipeline_name="shop_pipeline",
        destination="postgres",
        dataset_name="shop",
        # Progress plus memory/CPU every 10s in the dlt log, and the run history row at the end.
        progress=OpsTraceCollector(log_period=10),
    )
    try:
        print(pipeline.run(shop_source(simulate=args.simulate)))
    except PipelineStepFailed as exc:
        # Non-zero exit (or the exception, under Airflow) is what triggers retries and alerts.
        print(f"\nPipeline failed in step '{exc.step}'. Troubleshoot with:\n"
              f"  dlt pipeline {pipeline.pipeline_name} trace -v\n"
              f"  dlt pipeline {pipeline.pipeline_name} failed-jobs\n"
              f"  dlt pipeline {pipeline.pipeline_name} info", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
