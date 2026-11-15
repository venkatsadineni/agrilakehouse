"""Ingest soil map unit aggregated attributes from the USDA NRCS Soil Data Access service.

Endpoint: https://sdmdataaccess.nrcs.usda.gov/Tabular/post.rest  (no key; POST a SQL query as JSON)
Survey area symbols (e.g. TX303) usually equal state abbreviation + 3-digit county FIPS, but not
always. Verify for your partner counties. See docs/data_sources.md.
"""
from __future__ import annotations

from common import STATES, http_post_json, log, write_jsonl

SDA_URL = "https://sdmdataaccess.nrcs.usda.gov/Tabular/post.rest"

QUERY = """
SELECT l.areasymbol, m.mukey, m.musym, m.muname, m.muacres,
       a.aws0100wta, a.hydgrpdcd, a.niccdcd, a.drclassdcd
FROM legend l
INNER JOIN mapunit m ON m.lkey = l.lkey
INNER JOIN muaggatt a ON a.mukey = m.mukey
WHERE l.areasymbol LIKE '{state}%'
"""


def to_records(payload: dict) -> list[dict]:
    """With format JSON+COLUMNNAME, the first row of 'Table' holds the column names."""
    table = payload.get("Table") or []
    if len(table) < 2:
        return []
    header, rows = table[0], table[1:]
    return [dict(zip(header, row)) for row in rows]


def main() -> None:
    for state in STATES:
        payload = http_post_json(SDA_URL, {"query": QUERY.format(state=state), "format": "JSON+COLUMNNAME"})
        records = to_records(payload)
        log.info("SSURGO %s: %d map unit rows", state, len(records))
        write_jsonl(records, source="ssurgo", name=f"ssurgo_{state.lower()}")


if __name__ == "__main__":
    main()
