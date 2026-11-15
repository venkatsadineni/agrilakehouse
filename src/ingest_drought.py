"""Ingest weekly county drought statistics from the US Drought Monitor data services.

Endpoint: https://usdmdataservices.unl.edu/api/CountyStatistics/GetDroughtSeverityStatisticsByAreaPercent
No API key needed. statisticsType=1 returns cumulative percent area (D0 includes D1-D4).
Verify parameters against the current USDM data services documentation before production use.
"""
from __future__ import annotations

import time

from common import END_YEAR, START_YEAR, STATES, http_get_json, log, write_jsonl

USDM_URL = (
    "https://usdmdataservices.unl.edu/api/CountyStatistics/GetDroughtSeverityStatisticsByAreaPercent"
)


def fetch_year(state: str, year: int) -> list[dict]:
    params = {
        "aoi": state,
        "startdate": f"1/1/{year}",
        "enddate": f"12/31/{year}",
        "statisticsType": 1,
    }
    headers = {"Accept": "application/json"}
    data = http_get_json(USDM_URL, params=params, headers=headers)
    return data if isinstance(data, list) else []


def main() -> None:
    for state in STATES:
        records: list[dict] = []
        for year in range(START_YEAR, END_YEAR + 1):
            rows = fetch_year(state, year)
            log.info("USDM %s %d: %d rows", state, year, len(rows))
            records.extend(rows)
            time.sleep(0.5)
        write_jsonl(records, source="drought", name=f"drought_{state.lower()}")


if __name__ == "__main__":
    main()
