"""Ingest monthly station climate summaries (GSOM) from NOAA NCEI Climate Data Online for pilot counties.

Endpoint: https://www.ncei.noaa.gov/cdo-web/api/v2/data  (free token in the `token` header)
The service limits request rate, records per request and date range per request, so this script
queries one county and one year at a time and paginates. Verify limits in the current CDO v2 docs.
"""
from __future__ import annotations

import time

from common import END_YEAR, START_YEAR, get_secret, http_get_json, load_pilot_counties, log, write_jsonl

CDO_URL = "https://www.ncei.noaa.gov/cdo-web/api/v2/data"
PAGE_LIMIT = 1000
DATATYPES = ["PRCP", "TMAX", "TMIN"]


def fetch_county_year(token: str, county_fips: str, year: int) -> list[dict]:
    results: list[dict] = []
    offset = 1
    while True:
        params = [
            ("datasetid", "GSOM"),
            ("locationid", f"FIPS:{county_fips}"),
            ("startdate", f"{year}-01-01"),
            ("enddate", f"{year}-12-31"),
            ("units", "metric"),
            ("limit", PAGE_LIMIT),
            ("offset", offset),
        ] + [("datatypeid", dt) for dt in DATATYPES]
        payload = http_get_json(CDO_URL, params=params, headers={"token": token})
        batch = payload.get("results", []) if isinstance(payload, dict) else []
        for rec in batch:
            rec["county_fips"] = county_fips
        results.extend(batch)
        count = (payload.get("metadata", {}).get("resultset", {}) or {}).get("count", 0) if isinstance(payload, dict) else 0
        offset += PAGE_LIMIT
        time.sleep(0.4)  # stay under the rate limit
        if offset > count:
            break
    return results


def main() -> None:
    token = get_secret("noaa_token")
    counties = load_pilot_counties()
    records: list[dict] = []
    for c in counties:
        for year in range(START_YEAR, END_YEAR + 1):
            rows = fetch_county_year(token, c["county_fips"], year)
            log.info("NOAA %s %s %d: %d rows", c["county_fips"], c.get("county_name", ""), year, len(rows))
            records.extend(rows)
    write_jsonl(records, source="noaa", name="noaa_gsom_pilot")


if __name__ == "__main__":
    main()
