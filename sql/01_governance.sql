-- AgriLakehouse: access control and tags
-- Replace the group names with account-level groups from your identity provider.
--   agri_admins    : platform owners
--   agri_engineers : build and run pipelines
--   agri_analysts  : read silver/gold, work in sandbox
--   agri_readers   : read-only access to gold (partners)
-- Pipelines should run as a service principal that belongs to agri_engineers.

USE CATALOG agri_lakehouse;

-- Catalog level
GRANT USE CATALOG ON CATALOG agri_lakehouse TO `agri_admins`;
GRANT USE CATALOG ON CATALOG agri_lakehouse TO `agri_engineers`;
GRANT USE CATALOG ON CATALOG agri_lakehouse TO `agri_analysts`;
GRANT USE CATALOG ON CATALOG agri_lakehouse TO `agri_readers`;

-- Bronze: engineers only
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA bronze TO `agri_engineers`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME bronze.landing TO `agri_engineers`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME bronze._checkpoints TO `agri_engineers`;

-- Silver: engineers write, analysts read
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA silver TO `agri_engineers`;
GRANT USE SCHEMA, SELECT ON SCHEMA silver TO `agri_analysts`;

-- Gold: engineers write, analysts and partner readers read
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA gold TO `agri_engineers`;
GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `agri_analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `agri_readers`;

-- Governance: admins and engineers read; engineers (pipeline identity) write
GRANT USE SCHEMA, SELECT ON SCHEMA governance TO `agri_admins`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA governance TO `agri_engineers`;

-- Sandbox: analysts experiment
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA sandbox TO `agri_analysts`;

-- Tags (schema level). Tag syntax requires a recent Databricks runtime / SQL warehouse.
ALTER SCHEMA bronze     SET TAGS ('layer' = 'bronze', 'classification' = 'public', 'owner' = 'agri_admins');
ALTER SCHEMA silver     SET TAGS ('layer' = 'silver', 'classification' = 'public', 'owner' = 'agri_admins');
ALTER SCHEMA gold       SET TAGS ('layer' = 'gold',   'classification' = 'public', 'owner' = 'agri_admins');
ALTER SCHEMA governance SET TAGS ('layer' = 'governance', 'classification' = 'internal', 'owner' = 'agri_admins');

-- NOTE: Any farmer- or partner-contributed data must NOT go in these schemas.
-- Create a separate restricted catalog (for example agri_partner_data) with its own grants
-- and a signed data-sharing agreement. See docs/governance.md section 9.
