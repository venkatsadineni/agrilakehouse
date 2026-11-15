# AgriLakehouse

An open-source reference lakehouse for **rural agriculture data**, built on Azure Databricks, Delta Lake and Unity Catalog. It brings public USDA, NOAA, US Drought Monitor and soil data into one governed, documented platform that extension offices, nonprofits, co-ops and researchers can reuse at low cost.

> **Status:** early pilot (v0.1). Interfaces and table schemas may change.
> **Not agronomic advice.** Outputs are decision-support research artifacts. Always involve a qualified agronomist or your local extension office before acting on them.

## Why this exists

Small and mid-size farms, rural co-ops and the nonprofits that serve them rarely have the data engineering capacity to combine weather, drought, soil and yield data. Each organization ends up rebuilding the same pipelines. AgriLakehouse provides a documented, reusable starting point so that effort goes into answering local questions instead.

## What you get

- A **medallion architecture** (bronze, silver, gold) with Unity Catalog governance
- Ingestion scripts for **USDA NASS Quick Stats**, **US Drought Monitor**, **NOAA monthly climate summaries** and **USDA NRCS soil data (SSURGO via Soil Data Access)**
- Analysis-ready **gold tables**: weekly county drought features and county-year crop season features with yield anomalies, ready for forecasting research
- Built-in **data quality checks** that log to a governance table
- Documentation of architecture, data sources, governance and a data dictionary

## Architecture at a glance

```
 Public APIs ──► Landing volume ──► Bronze ──► Silver ──► Gold ──► Research / dashboards / models
 (NASS, USDM,    (raw JSONL,        (Auto      (typed,    (county   (drought early warning,
  NOAA, SSURGO)   immutable)         Loader)    cleaned,   features) yield anomaly studies)
                                                deduped)
                          Unity Catalog: access control, lineage, tags, DQ logging
```

Full details are in [docs/architecture.md](docs/architecture.md).

## Repository layout

```
agrilakehouse/
├── README.md
├── config/
│   └── pilot_counties.csv        # counties used for NOAA weather pulls (edit this)
├── docs/
│   ├── architecture.md
│   ├── data_sources.md
│   ├── governance.md
│   ├── data_dictionary.md
│   └── outreach_email.md
├── sql/
│   ├── 00_setup_catalog.sql      # catalog, schemas, volumes, governance tables
│   └── 01_governance.sql         # grants, tags, comments
└── src/
    ├── common.py                 # config, HTTP, landing writes, DQ helper
    ├── ingest_nass.py
    ├── ingest_drought.py
    ├── ingest_noaa.py
    ├── ingest_ssurgo.py
    ├── bronze_load.py            # Auto Loader: landing -> bronze
    ├── silver_transform.py
    ├── gold_features.py
    └── run_pipeline.py           # runs everything end to end
```

## Prerequisites

- Azure Databricks workspace with **Unity Catalog** enabled
- Permission to create a catalog (or an existing catalog you can use; see `AGRI_CATALOG`)
- Free API keys:
  - USDA NASS Quick Stats: https://quickstats.nass.usda.gov/api
  - NOAA NCEI Climate Data Online token: https://www.ncdc.noaa.gov/cdo-web/token
- Python packages: `requests` (preinstalled on Databricks runtimes)

## Quick start

1. **Clone** this repo into Databricks Repos (or Git folders).
2. **Create the objects.** Run `sql/00_setup_catalog.sql` and then `sql/01_governance.sql` in a SQL editor. Edit the group names in `01_governance.sql` first to match your account groups.
3. **Store secrets.** Create a secret scope and add the keys:
   ```bash
   databricks secrets create-scope agrilakehouse
   databricks secrets put-secret agrilakehouse nass_api_key
   databricks secrets put-secret agrilakehouse noaa_token
   ```
4. **Configure the pilot.** Edit `config/pilot_counties.csv` with your partner's counties. Set environment variables or job parameters if you want different defaults:

   | Variable | Default | Meaning |
   |---|---|---|
   | `AGRI_CATALOG` | `agri_lakehouse` | Unity Catalog catalog name |
   | `AGRI_SECRET_SCOPE` | `agrilakehouse` | Databricks secret scope |
   | `AGRI_STATES` | `TX` | Comma-separated state abbreviations for NASS, drought and soil |
   | `AGRI_START_YEAR` | `2010` | First year to ingest |

5. **Run the pipeline.** Run `src/run_pipeline.py` as a job task, or run each stage as its own task in a Databricks Workflow in this order: ingest (4 scripts in parallel) → `bronze_load.py` → `silver_transform.py` → `gold_features.py`.
6. **Explore.** Query `agri_lakehouse.gold.county_drought_weekly_features` and `agri_lakehouse.gold.county_crop_season_features`.

## Cost control

- Data volumes are small. Use a single-node job cluster or serverless compute with auto-termination.
- Schedule the pipeline weekly (drought data updates weekly; NASS and SSURGO change rarely).
- Nonprofits may qualify for cloud or Databricks social-impact credits. Check with your account team.

## Data quality and governance

Every silver table runs rule-based checks and logs results to `agri_lakehouse.governance.dq_results`. Access is managed with Unity Catalog groups, and all sources are public by default. See [docs/governance.md](docs/governance.md) for the policy, including how any future farmer-contributed data must be handled.

## Known limitations

- Source API endpoints and parameters can change. Each ingestion script lists the endpoint it uses; verify against the provider's current documentation before a production run.
- NOAA data uses county-level monthly summaries for a configured list of pilot counties, not full daily coverage.
- Soil data is joined by survey area symbol, which maps to county FIPS for most but not all areas.
- Silver tables are rebuilt from bronze on each run (simple and idempotent at this data size). Move to incremental or Lakeflow pipelines if volumes grow.

## Roadmap

- [ ] Daily weather (GHCN-Daily) and satellite vegetation indices
- [ ] Baseline drought and yield forecasting models with documented validation
- [ ] Retrieval-based advisory assistant over land-grant extension publications
- [ ] Dashboard for extension staff
- [ ] Spanish-language documentation and tools

## Contributing

Issues and pull requests are welcome, especially from extension staff, agronomists and data engineers. Please describe the agricultural use case behind a change. Add tests or sample outputs where possible.

## License

Apache-2.0 is recommended for this project. Add a `LICENSE` file before publishing.

## Acknowledgments

Data is provided by USDA NASS, USDA NRCS, NOAA NCEI and the National Drought Mitigation Center. Please follow each provider's citation and terms of use. See [docs/data_sources.md](docs/data_sources.md).
