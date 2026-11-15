"""Ingest county crop yield and harvested area from USDA NASS Quick Stats into the landing volume.

Endpoint: https://quickstats.nass.usda.gov/api/api_GET/  (requires a free API key)
Verify parameters against the current Quick Stats API documentation before production use.
"""
from __future__ import annotations

import time

from common import (COMMODITIES, END_YEAR, NASS_STATISTICS, START_YEAR, STATES, get_secret, http_get_json,
                    log, write_jsonl)

NASS_URL = "https://quickstats.nass.usda.gov/api/api_GET/"


def fetch(api_key: str, state: str, commodity: str, statistic: str) -> list[dict]:
    params = {
        "key": api_key,
        "source_desc": "SURVEY",
        "commodity_desc": commodity,
        "statisticcat_desc": statistic,
        "agg_level_desc": "COUNTY",
        "state_alpha": state,
        "year__GE": START_YEAR,
        "year__LE": END_YEAR,
        "format": "JSON",
    }
    try:
        payload = http_get_json(NASS_URL, params=params)
    except Exception as exc:  # NASS returns HTTP 400 when a query matches no records
        log.warning("NASS %s/%s/%s returned no data or failed: %s", state, commodity, statistic, exc)
        return []
    return payload.get("data", [])


def main() -> None:
    api_key = get_secret("nass_api_key")
    for state in STATES:
        records: list[dict] = []
        for commodity in COMMODITIES:
            for statistic in NASS_STATISTICS:
                rows = fetch(api_key, state, commodity, statistic)
                log.info("NASS %s %s %s: %d rows", state, commodity, statistic, len(rows))
                records.extend(rows)
                time.sleep(1)  # be polite to the API
        write_jsonl(records, source="nass", name=f"nass_{state.lower()}")


if __name__ == "__main__":
    main()
