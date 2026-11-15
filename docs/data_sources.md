# Data Sources

All sources below are free public data. **Verify each provider's current API documentation, endpoint paths, parameters, rate limits and terms of use before running in production.** Endpoints and parameters in the ingestion scripts were written from provider documentation and may change.

## Summary

| Source | Content | Granularity | Access | Refresh | Used by |
|---|---|---|---|---|---|
| USDA NASS Quick Stats | Crop yield, area planted and harvested, production | County, annual | REST API, free key | Annual (with preliminary updates) | `ingest_nass.py` |
| US Drought Monitor (USDM) | Drought severity, percent area in D0 to D4 | County, weekly | REST API, no key | Weekly (Thursdays) | `ingest_drought.py` |
| NOAA NCEI Climate Data Online (GSOM) | Monthly precipitation and temperature summaries | Station, monthly, queried by county | REST API, free token | Monthly | `ingest_noaa.py` |
| USDA NRCS Soil Data Access (SSURGO) | Soil water capacity, drainage, hydrologic group, capability class | Map unit | REST/SQL endpoint, no key | Annual | `ingest_ssurgo.py` |

## 1. USDA NASS Quick Stats

- **What:** National Agricultural Statistics Service survey and census data.
- **Endpoint used:** `https://quickstats.nass.usda.gov/api/api_GET/`
- **Key parameters:** `source_desc=SURVEY`, `commodity_desc`, `statisticcat_desc` (`YIELD`, `AREA HARVESTED`), `agg_level_desc=COUNTY`, `state_alpha`, `year__GE`
- **Access:** API key required (free). Store as secret `nass_api_key`.
- **Limits:** A single request returns a limited number of records. The script queries one commodity, one state and one statistic at a time to stay under the limit.
- **Caveats:**
  - Values may be suppressed (shown as `(D)`) to protect respondent confidentiality, or marked `(NA)`/`(Z)`. Silver flags these and stores null.
  - County code `998` means combined "other" counties and is flagged, not treated as a real county.
  - Units differ by commodity (for example bushels per acre vs pounds per acre for cotton). Always use `unit_desc`.
  - Not every county has data every year.

## 2. US Drought Monitor

- **What:** Weekly drought classification published by the National Drought Mitigation Center, USDA and NOAA.
- **Endpoint used:** `https://usdmdataservices.unl.edu/api/CountyStatistics/GetDroughtSeverityStatisticsByAreaPercent`
- **Key parameters:** `aoi` (state abbreviation), `startdate`, `enddate` (M/D/YYYY), `statisticsType=1`
- **Access:** No key.
- **Caveats:**
  - Percentages are cumulative with `statisticsType=1` (D0 includes D1 through D4). The Drought Severity and Coverage Index (DSCI) is computed as the sum D0+D1+D2+D3+D4 (range 0 to 500).
  - The map is a blend of indicators and expert judgment, not a direct measurement.
  - Confirm the `statisticsType` meaning in the current USDM data services documentation.

## 3. NOAA NCEI Climate Data Online (GSOM)

- **What:** Global Summary of the Month: monthly precipitation (`PRCP`), maximum and minimum temperature (`TMAX`, `TMIN`), average temperature (`TAVG`) per weather station.
- **Endpoint used:** `https://www.ncei.noaa.gov/cdo-web/api/v2/data`
- **Key parameters:** `datasetid=GSOM`, `locationid=FIPS:<county FIPS>`, `datatypeid`, `startdate`, `enddate`, `units=metric`, `limit`, `offset`
- **Access:** Free token sent in a `token` header. Store as secret `noaa_token`.
- **Limits:** The service enforces rate limits and a per-request record limit and date range. The script paginates and pauses between calls. Because of rate limits the pilot queries a configured list of counties (`config/pilot_counties.csv`).
- **Caveats:**
  - Station coverage varies by county, and some counties have no stations. Silver reports `n_stations` so thin coverage is visible.
  - County values are simple averages across stations, not spatial interpolations.
  - A gridded product (for example nClimGrid) or GHCN-Daily on public cloud storage is a better future source for full coverage.

## 4. USDA NRCS Soil Data Access (SSURGO)

- **What:** Soil survey data. The script pulls map unit aggregated attributes: available water storage 0 to 100 cm (`aws0100wta`), hydrologic group (`hydgrpdcd`), nonirrigated capability class (`niccdcd`), drainage class (`drclassdcd`), plus map unit acres.
- **Endpoint used:** `https://sdmdataaccess.nrcs.usda.gov/Tabular/post.rest`
- **Access:** No key. A SQL query is posted as JSON.
- **Caveats:**
  - Survey area symbols (for example `TX303`) usually equal the state abbreviation plus the 3-digit county FIPS, but not for every survey area. Verify for your partner counties.
  - County values are acre-weighted means of map unit values, not field-level truth. Local variation is large.

## Citation and terms

US federal government data is generally free to reuse, but providers ask for attribution and may have specific terms. Cite each source in any publication. Suggested pattern:

> USDA National Agricultural Statistics Service, Quick Stats, accessed [date]. | The U.S. Drought Monitor is jointly produced by the National Drought Mitigation Center at the University of Nebraska-Lincoln, USDA and NOAA. | NOAA National Centers for Environmental Information, Climate Data Online, accessed [date]. | USDA Natural Resources Conservation Service, Soil Survey Staff, Soil Data Access, accessed [date].

## Candidate future sources

- GHCN-Daily (daily station weather)
- Satellite vegetation indices (MODIS or Sentinel NDVI)
- USDA Cropland Data Layer
- USDA Risk Management Agency crop insurance data
- Local extension variety trial and planting date data (with partner permission)
