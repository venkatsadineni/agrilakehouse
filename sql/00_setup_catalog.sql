-- AgriLakehouse: catalog, schemas, volumes and governance tables
-- Run in a Databricks SQL editor or notebook with permission to create a catalog.
-- Change the catalog name here AND set AGRI_CATALOG to the same value.
-- If your metastore has no default storage, add: MANAGED LOCATION 'abfss://<container>@<account>.dfs.core.windows.net/<path>'

CREATE CATALOG IF NOT EXISTS agri_lakehouse
  COMMENT 'Open reference lakehouse for rural agriculture data (USDA, NOAA, drought, soil).';

USE CATALOG agri_lakehouse;

CREATE SCHEMA IF NOT EXISTS bronze     COMMENT 'Raw data as received, plus load metadata.';
CREATE SCHEMA IF NOT EXISTS silver     COMMENT 'Typed, cleaned and deduplicated entity tables.';
CREATE SCHEMA IF NOT EXISTS gold       COMMENT 'Analysis-ready county feature tables.';
CREATE SCHEMA IF NOT EXISTS governance COMMENT 'Data quality results and pipeline run history.';
CREATE SCHEMA IF NOT EXISTS sandbox    COMMENT 'Analyst experiments. Not production.';

-- Managed volumes for raw landing files and Auto Loader checkpoints
CREATE VOLUME IF NOT EXISTS bronze.landing
  COMMENT 'Immutable raw JSONL files, partitioned by source and run date.';
CREATE VOLUME IF NOT EXISTS bronze._checkpoints
  COMMENT 'Auto Loader schema and checkpoint locations.';

-- Governance tables
CREATE TABLE IF NOT EXISTS governance.dq_results (
  checked_at   TIMESTAMP COMMENT 'When the check ran',
  table_name   STRING    COMMENT 'Fully qualified table checked',
  rule_name    STRING    COMMENT 'Rule label',
  rule_expr    STRING    COMMENT 'SQL expression that should be true for every row',
  failed_rows  BIGINT    COMMENT 'Rows failing the rule',
  total_rows   BIGINT    COMMENT 'Rows checked',
  fail_rate    DOUBLE    COMMENT 'failed_rows / total_rows',
  passed       BOOLEAN   COMMENT 'Whether the rule passed its threshold'
) COMMENT 'Append-only log of data quality rule results.';

CREATE TABLE IF NOT EXISTS governance.pipeline_runs (
  run_id       STRING    COMMENT 'Identifier shared by all stages of one run',
  stage        STRING    COMMENT 'Pipeline stage name',
  started_at   TIMESTAMP,
  finished_at  TIMESTAMP,
  status       STRING    COMMENT 'SUCCESS or FAILED',
  message      STRING    COMMENT 'Error message or summary'
) COMMENT 'One row per pipeline stage per run.';
