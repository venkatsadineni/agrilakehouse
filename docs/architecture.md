# AgriLakehouse Architecture

## 1. Goals

1. **Reusable.** Another organization should be able to deploy the platform in a day and swap in its own counties.
2. **Low cost.** Data volumes are small, so compute should be minimal and auto-terminating.
3. **Governed and trustworthy.** Every table has an owner, a description, lineage and quality checks.
4. **Transparent.** Methods, assumptions and limitations are documented so results can be reviewed and cited.
5. **Portable.** Open formats (Delta, Parquet, JSON) and plain PySpark and SQL, so the logic can move off Databricks if needed.

## 2. Logical architecture

```mermaid
flowchart LR
    subgraph Sources
        A1[USDA NASS Quick Stats]
        A2[US Drought Monitor]
        A3[NOAA NCEI Climate Data]
        A4[USDA NRCS Soil Data Access]
    end

    subgraph Ingestion
        B1[Python ingest scripts]
    end

    subgraph Lakehouse["Unity Catalog: agri_lakehouse"]
        L[(bronze.landing volume<br/>raw JSONL)]
        BR[bronze.raw_* tables]
        SI[silver.* typed and deduped]
        GO[gold.* county features]
        GV[governance.dq_results<br/>governance.pipeline_runs]
    end

    subgraph Consumers
        C1[Notebooks and research]
        C2[ML models]
        C3[Dashboards]
        C4[Advisory assistant]
    end

    A1 & A2 & A3 & A4 --> B1 --> L --> BR --> SI --> GO
    SI -.checks.-> GV
    GO --> C1 & C2 & C3 & C4
```

## 3. Layers

| Layer | Schema | Purpose | Rules |
|---|---|---|---|
| Landing | `bronze.landing` (volume) | Immutable raw files exactly as received, partitioned by source and run date | Never edited; used for replay and audit |
| Bronze | `bronze` | Raw records loaded with Auto Loader, plus `_source_file` and `_ingested_at` | All columns stored as strings; schema evolution allowed; no business logic |
| Silver | `silver` | Typed, deduplicated, standardized keys (`county_fips`), suppressed values flagged | Data quality checks run here; one table per entity |
| Gold | `gold` | Analysis-ready feature tables for research and modeling | Documented definitions; stable column names |
| Governance | `governance` | Data quality results and pipeline run history | Append-only |

## 4. Tables

| Table | Grain | Source |
|---|---|---|
| `bronze.raw_nass` | One NASS record | NASS Quick Stats |
| `bronze.raw_drought` | County and week | US Drought Monitor |
| `bronze.raw_noaa` | Station, month, datatype | NOAA GSOM |
| `bronze.raw_ssurgo` | Soil map unit | NRCS Soil Data Access |
| `silver.nass_crop_stats` | County, year, statistic | NASS |
| `silver.drought_weekly_county` | County and week | USDM |
| `silver.weather_monthly_county` | County and month | NOAA |
| `silver.soil_county` | Survey area (county) | NRCS |
| `gold.county_drought_weekly_features` | County and week | Drought + weather + soil |
| `gold.county_crop_season_features` | County, year, commodity | Yield + season drought + weather + soil |

## 5. Orchestration

A Databricks Workflow with four stages, run weekly:

```
ingest_nass ─┐
ingest_drought ─┼─► bronze_load ─► silver_transform ─► gold_features
ingest_noaa ─┤
ingest_ssurgo ─┘
```

- Each ingest script writes new JSONL files into the landing volume under `source/YYYY-MM-DD/`.
- `bronze_load.py` uses Auto Loader with `trigger(availableNow=True)`, so only new files are processed and checkpoints make reruns safe.
- Silver and gold tables are rebuilt from upstream tables on each run (full overwrite). This is simple, idempotent and cheap at pilot scale.

## 6. Security and governance (summary)

- Unity Catalog is the single access-control and lineage layer. Access is granted to **groups**, never individuals.
- API keys live in a Databricks **secret scope**, never in code or notebooks.
- All pilot sources are public, but the catalog is structured so a separate restricted schema or catalog can hold any future farmer-contributed data. See `governance.md`.

## 7. Cost and performance

- Total data is in the low gigabytes. A single-node job cluster or serverless compute is enough.
- Set auto-termination and run weekly.
- Prefer Photon-free, small clusters for this workload. Z-ordering or liquid clustering is unnecessary at this size.

## 8. Machine learning path

1. **Baselines first.** Use climatology and trailing-average yield as comparison points.
2. **Features.** Gold tables provide drought indices, rolling windows, season precipitation, temperature and soil water capacity.
3. **Models.** Gradient boosting or regularized regression for yield anomalies and drought-stress classification, tracked with MLflow.
4. **Validation.** Use spatially and temporally blocked cross-validation (leave-one-year-out and leave-one-county-out) to avoid optimistic estimates. Report uncertainty and failure cases.
5. **Documentation.** Publish a model card for each model: data, method, metrics, limitations and appropriate use.

LLMs are used around the models (code assistance, documentation, a retrieval-based advisory assistant), not as the forecasting method.

## 9. Key design decisions

| Decision | Choice | Reason |
|---|---|---|
| Table format | Delta Lake | ACID, time travel, open format |
| Ingestion pattern | Landing files + Auto Loader | Replayable, auditable, handles schema drift |
| Bronze typing | All strings | Prevents load failures from odd source values |
| Weather granularity | Monthly county (pilot) | Small, simple and sufficient for season-level research; daily is on the roadmap |
| Silver rebuild | Full overwrite | Simplicity at small scale |
| County key | 5-digit FIPS as string | Standard join key across all sources |

## 10. Risks and mitigations

| Risk | Mitigation |
|---|---|
| Source API changes or outages | Retries, raw landing files for replay, endpoints documented per script |
| Suppressed or missing NASS values | Flagged in silver, never imputed silently |
| Soil to county mapping imperfect | Documented caveat; verify for partner counties |
| Model overconfidence | Blocked validation, model cards, human expert review |
| Misuse of outputs as advice | Clear disclaimers and extension partner review |
