# Data Dictionary

Catalog: `agri_lakehouse` (configurable). All `county_fips` columns are 5-character strings (2-digit state FIPS + 3-digit county code).

## Bronze

All columns are strings, plus metadata columns.

| Table | Notes |
|---|---|
| `bronze.raw_nass` | NASS Quick Stats columns as returned (for example `year`, `state_alpha`, `state_fips_code`, `county_code`, `county_name`, `commodity_desc`, `statisticcat_desc`, `short_desc`, `unit_desc`, `Value`, `prodn_practice_desc`, `class_desc`) |
| `bronze.raw_drought` | USDM county statistics (`MapDate`, `FIPS`, `County`, `State`, `None`, `D0` to `D4`, `ValidStart`, `ValidEnd`, `StatisticFormatID`) |
| `bronze.raw_noaa` | GSOM records (`date`, `datatype`, `station`, `value`, `attributes`) plus `county_fips` added at ingestion |
| `bronze.raw_ssurgo` | Soil map unit rows (`areasymbol`, `mukey`, `musym`, `muname`, `muacres`, `aws0100wta`, `hydgrpdcd`, `niccdcd`, `drclassdcd`) |

Metadata columns on every bronze table: `_source_file` (landing file path), `_ingested_at` (timestamp).

## Silver

### `silver.nass_crop_stats`
Grain: one county, year and NASS statistic description (after deduplication).

| Column | Type | Description |
|---|---|---|
| `county_fips` | string | 5-digit county FIPS |
| `state_alpha` | string | State abbreviation |
| `county_name` | string | County name |
| `year` | int | Crop year |
| `commodity` | string | Commodity (for example CORN, COTTON) |
| `statistic` | string | `YIELD` or `AREA HARVESTED` |
| `short_desc` | string | NASS short description (includes unit and practice) |
| `class_desc` | string | Commodity class |
| `prodn_practice` | string | Production practice (for example `ALL PRODUCTION PRACTICES`, `IRRIGATED`) |
| `unit_desc` | string | Unit of measure (for example `BU / ACRE`) |
| `value` | double | Numeric value; null if suppressed or unavailable |
| `is_suppressed` | boolean | True when the source value was a suppression or NA code |
| `is_combined_counties` | boolean | True for county code 998 (other combined counties) |
| `_ingested_at` | timestamp | Latest load time of the record |

### `silver.drought_weekly_county`
Grain: county and week.

| Column | Type | Description |
|---|---|---|
| `county_fips` | string | 5-digit county FIPS |
| `state_alpha` | string | State abbreviation |
| `county_name` | string | County name |
| `map_date` | date | USDM map date |
| `pct_none` | double | Percent of county area with no drought |
| `pct_d0` to `pct_d4` | double | Percent of area at or above each drought category (cumulative) |
| `dsci` | double | Drought Severity and Coverage Index = D0+D1+D2+D3+D4 (0 to 500) |

### `silver.weather_monthly_county`
Grain: county and month.

| Column | Type | Description |
|---|---|---|
| `county_fips` | string | 5-digit county FIPS |
| `month_start` | date | First day of month |
| `precip_mm` | double | Mean monthly precipitation across stations (mm) |
| `tmax_c` | double | Mean monthly maximum temperature across stations (°C) |
| `tmin_c` | double | Mean monthly minimum temperature across stations (°C) |
| `n_stations` | int | Number of stations contributing precipitation |

### `silver.soil_county`
Grain: survey area symbol (approximately county).

| Column | Type | Description |
|---|---|---|
| `areasymbol` | string | NRCS survey area symbol |
| `county_fips` | string | Derived: state FIPS + last 3 characters of area symbol (verify) |
| `awc_0_100cm_mm` | double | Acre-weighted mean available water storage for the top 100 cm, in millimeters (SSURGO `aws0100wta` is in centimeters and is multiplied by 10) |
| `dominant_hydgrp` | string | Most common hydrologic soil group by acres |
| `mapped_acres` | double | Total map unit acres included |

> `county_fips` is null for survey area symbols that do not match the pattern two letters plus three digits.

## Gold

### `gold.county_drought_weekly_features`
Grain: county and week.

| Column | Type | Description |
|---|---|---|
| `county_fips`, `state_alpha`, `county_name`, `map_date` | | Keys and labels |
| `dsci` | double | Weekly DSCI |
| `pct_d1`, `pct_d2` | double | Percent of area at or above D1 and D2 |
| `dsci_4wk_avg` | double | Mean DSCI over the current and previous 3 weeks |
| `dsci_8wk_avg` | double | Mean DSCI over the current and previous 7 weeks |
| `dsci_change_4wk` | double | DSCI minus DSCI four weeks earlier |
| `precip_mm_month` | double | Precipitation for the month containing `map_date` (null if no stations) |
| `awc_0_100cm_mm` | double | County available water storage |

### `gold.county_crop_season_features`
Grain: county, year, commodity and yield series (all production practices, county-level rows only). Intended as a modeling table.

| Column | Type | Description |
|---|---|---|
| `county_fips`, `state_alpha`, `county_name`, `year`, `commodity` | | Keys and labels |
| `yield_series` | string | NASS `short_desc` (separates classes such as winter vs spring wheat) |
| `yield_value` | double | NASS yield |
| `yield_unit` | string | Unit of yield |
| `yield_trailing5_mean` | double | Mean yield for the previous 5 available years |
| `yield_anomaly_pct` | double | (yield minus trailing mean) / trailing mean x 100 |
| `season_dsci_mean` | double | Mean weekly DSCI, April to September |
| `season_dsci_max` | double | Maximum weekly DSCI, April to September |
| `season_weeks_d2_over_50` | int | Weeks with at least 50% of the county in D2 or worse |
| `season_precip_mm` | double | Sum of monthly precipitation, April to September |
| `season_tmax_c_mean` | double | Mean of monthly maximum temperature, April to September |
| `season_weather_months` | int | Number of April to September months with precipitation data (6 = complete; fewer means `season_precip_mm` is understated) |
| `awc_0_100cm_mm` | double | County available water storage |

## Governance

### `governance.dq_results`
| Column | Description |
|---|---|
| `checked_at` | Timestamp |
| `table_name` | Table checked |
| `rule_name` | Rule label |
| `rule_expr` | SQL expression that should be true |
| `failed_rows`, `total_rows` | Counts |
| `fail_rate` | `failed_rows / total_rows` |
| `passed` | Whether the rule passed its threshold |

### `governance.pipeline_runs`
| Column | Description |
|---|---|
| `run_id`, `stage`, `started_at`, `finished_at`, `status`, `message` | One row per stage per run |
