"""Shared helpers for AgriLakehouse: configuration, HTTP, landing-zone writes and data quality checks.

All stage scripts live in the same folder, so they import this module with `from common import ...`.
"""
from __future__ import annotations

import csv
import json
import logging
import os
import time
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("agrilakehouse")

# --------------------------------------------------------------------------------------
# Configuration (override with environment variables or job parameters)
# --------------------------------------------------------------------------------------
CATALOG = os.getenv("AGRI_CATALOG", "agri_lakehouse")
SECRET_SCOPE = os.getenv("AGRI_SECRET_SCOPE", "agrilakehouse")
STATES = [s.strip().upper() for s in os.getenv("AGRI_STATES", "TX").split(",") if s.strip()]
START_YEAR = int(os.getenv("AGRI_START_YEAR", "2010"))
END_YEAR = int(os.getenv("AGRI_END_YEAR", str(date.today().year)))

LANDING_ROOT = f"/Volumes/{CATALOG}/bronze/landing"
CHECKPOINT_ROOT = f"/Volumes/{CATALOG}/bronze/_checkpoints"

COMMODITIES = ["CORN", "SOYBEANS", "WHEAT", "COTTON", "SORGHUM"]
NASS_STATISTICS = ["YIELD", "AREA HARVESTED"]

STATE_FIPS = {
    "AL": "01", "AK": "02", "AZ": "04", "AR": "05", "CA": "06", "CO": "08", "CT": "09", "DE": "10",
    "DC": "11", "FL": "12", "GA": "13", "HI": "15", "ID": "16", "IL": "17", "IN": "18", "IA": "19",
    "KS": "20", "KY": "21", "LA": "22", "ME": "23", "MD": "24", "MA": "25", "MI": "26", "MN": "27",
    "MS": "28", "MO": "29", "MT": "30", "NE": "31", "NV": "32", "NH": "33", "NJ": "34", "NM": "35",
    "NY": "36", "NC": "37", "ND": "38", "OH": "39", "OK": "40", "OR": "41", "PA": "42", "RI": "44",
    "SC": "45", "SD": "46", "TN": "47", "TX": "48", "UT": "49", "VT": "50", "VA": "51", "WA": "53",
    "WV": "54", "WI": "55", "WY": "56",
}

RUN_DATE = date.today().isoformat()


# --------------------------------------------------------------------------------------
# Secrets
# --------------------------------------------------------------------------------------
def get_secret(key: str) -> str:
    """Read a secret from the Databricks secret scope, falling back to an environment variable.

    The environment variable name is the key upper-cased, for example NASS_API_KEY.
    """
    try:
        from pyspark.dbutils import DBUtils  # type: ignore
        from pyspark.sql import SparkSession

        return DBUtils(SparkSession.builder.getOrCreate()).secrets.get(scope=SECRET_SCOPE, key=key)
    except Exception:  # not on Databricks, or secret missing
        value = os.getenv(key.upper())
        if not value:
            raise RuntimeError(
                f"Secret '{key}' not found in scope '{SECRET_SCOPE}' and env var {key.upper()} is not set."
            )
        return value


# --------------------------------------------------------------------------------------
# Config files
# --------------------------------------------------------------------------------------
def repo_root() -> Path:
    env = os.getenv("AGRI_REPO_ROOT")
    if env:
        return Path(env)
    try:
        return Path(__file__).resolve().parent.parent
    except NameError:  # interactive notebook
        return Path.cwd()


def load_pilot_counties() -> list[dict[str, str]]:
    path = repo_root() / "config" / "pilot_counties.csv"
    with open(path, newline="") as f:
        rows = [{k: (v or "").strip() for k, v in r.items()} for r in csv.DictReader(f)]
    return [r for r in rows if r.get("county_fips")]


# --------------------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------------------
def http_get_json(
    url: str,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    retries: int = 5,
    timeout: int = 120,
) -> Any:
    """GET a URL and return parsed JSON, retrying with exponential backoff on transient errors."""
    delay = 2.0
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, params=params, headers=headers, timeout=timeout)
            if resp.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
            resp.raise_for_status()
            return resp.json()
        except (requests.RequestException, ValueError) as exc:
            if attempt == retries:
                raise
            log.warning("GET %s failed (%s). Retry %d/%d in %.0fs", url, exc, attempt, retries, delay)
            time.sleep(delay)
            delay *= 2


def http_post_json(url: str, payload: dict[str, Any], retries: int = 5, timeout: int = 300) -> Any:
    delay = 2.0
    for attempt in range(1, retries + 1):
        try:
            resp = requests.post(url, json=payload, timeout=timeout)
            if resp.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
            resp.raise_for_status()
            return resp.json()
        except (requests.RequestException, ValueError) as exc:
            if attempt == retries:
                raise
            log.warning("POST %s failed (%s). Retry %d/%d in %.0fs", url, exc, attempt, retries, delay)
            time.sleep(delay)
            delay *= 2


# --------------------------------------------------------------------------------------
# Landing zone
# --------------------------------------------------------------------------------------
def write_jsonl(records: Iterable[dict[str, Any]], source: str, name: str) -> int:
    """Write records as newline-delimited JSON into the landing volume. Returns the record count."""
    out_dir = Path(LANDING_ROOT) / source / RUN_DATE
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{name}.jsonl"
    count = 0
    with open(out_path, "w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            count += 1
    log.info("Wrote %d records to %s", count, out_path)
    return count


# --------------------------------------------------------------------------------------
# Spark helpers
# --------------------------------------------------------------------------------------
def get_spark():
    from pyspark.sql import SparkSession

    return SparkSession.builder.getOrCreate()


def fq(schema: str, table: str) -> str:
    return f"{CATALOG}.{schema}.{table}"


def log_stage(run_id: str, stage: str, started: datetime, status: str, message: str = "") -> None:
    spark = get_spark()
    spark.createDataFrame(
        [(run_id, stage, started, datetime.now(timezone.utc), status, message[:2000])],
        "run_id string, stage string, started_at timestamp, finished_at timestamp, status string, message string",
    ).write.mode("append").saveAsTable(fq("governance", "pipeline_runs"))


def new_run_id() -> str:
    return f"{RUN_DATE}-{uuid.uuid4().hex[:8]}"


# --------------------------------------------------------------------------------------
# Data quality
# --------------------------------------------------------------------------------------
def run_dq(df, table_name: str, rules: dict[str, str], max_fail_rate: float = 0.02, fail_hard: bool = True) -> None:
    """Evaluate SQL rules against a DataFrame, log to governance.dq_results and optionally raise.

    rules maps a rule name to a SQL boolean expression that should be TRUE for every valid row.
    Rows where the expression evaluates to NULL count as failures.
    """
    from pyspark.sql import functions as F

    spark = get_spark()
    total = df.count()
    aggs = [
        F.sum(F.when(F.coalesce(F.expr(expr), F.lit(False)), 0).otherwise(1)).alias(name)
        for name, expr in rules.items()
    ]
    failed = df.agg(*aggs).collect()[0].asDict() if total else {n: 0 for n in rules}

    now = datetime.now(timezone.utc)
    rows, breaches = [], []
    for name, expr in rules.items():
        f = int(failed.get(name) or 0)
        rate = (f / total) if total else 0.0
        passed = rate <= max_fail_rate
        rows.append((now, table_name, name, expr, f, total, rate, passed))
        if not passed:
            breaches.append(f"{name}: {f}/{total} ({rate:.1%})")
    spark.createDataFrame(
        rows,
        "checked_at timestamp, table_name string, rule_name string, rule_expr string, "
        "failed_rows long, total_rows long, fail_rate double, passed boolean",
    ).write.mode("append").saveAsTable(fq("governance", "dq_results"))

    if total == 0:
        log.warning("DQ: %s is empty", table_name)
    if breaches:
        msg = f"Data quality rules failed for {table_name}: " + "; ".join(breaches)
        if fail_hard:
            raise RuntimeError(msg)
        log.warning(msg)
