"""Run the full AgriLakehouse pipeline: ingest -> bronze -> silver -> gold.

Usage on Databricks: run as a job task (spark_python_task) or from a notebook:
    %run ./run_pipeline  (or: import run_pipeline; run_pipeline.main())

Each stage is logged to governance.pipeline_runs. The first failure stops the run.
You can also run the stages as separate Workflow tasks; see the README.
"""
from __future__ import annotations

import importlib
from datetime import datetime, timezone

from common import log, log_stage, new_run_id

STAGES = [
    "ingest_nass",
    "ingest_drought",
    "ingest_noaa",
    "ingest_ssurgo",
    "bronze_load",
    "silver_transform",
    "gold_features",
]


def main() -> None:
    run_id = new_run_id()
    log.info("Starting pipeline run %s", run_id)
    for stage in STAGES:
        started = datetime.now(timezone.utc)
        try:
            importlib.import_module(stage).main()
        except Exception as exc:
            log_stage(run_id, stage, started, "FAILED", repr(exc))
            log.exception("Stage %s failed", stage)
            raise
        log_stage(run_id, stage, started, "SUCCESS")
    log.info("Pipeline run %s finished", run_id)


if __name__ == "__main__":
    main()
