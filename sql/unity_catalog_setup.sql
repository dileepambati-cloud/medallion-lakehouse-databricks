-- Unity Catalog setup for the Rx lakehouse.
-- Run once per environment as a metastore / catalog admin (SQL warehouse or notebook).
-- For prod, replace rx_lakehouse_dev with rx_lakehouse (matches databricks.yml targets).
--
-- Layout
--   <catalog>.landing.files      volume where upstream drops raw files
--   <catalog>.bronze.*           raw records + load metadata
--   <catalog>.silver.*           typed / validated / deduped, plus quarantine
--   <catalog>.gold.*             reporting tables

CREATE CATALOG IF NOT EXISTS rx_lakehouse_dev
  COMMENT 'Pharmacy claims lakehouse (dev)';

USE CATALOG rx_lakehouse_dev;

CREATE SCHEMA IF NOT EXISTS landing COMMENT 'Raw file drops from upstream feeds';
CREATE SCHEMA IF NOT EXISTS bronze  COMMENT 'As-delivered records with load metadata';
CREATE SCHEMA IF NOT EXISTS silver  COMMENT 'Typed, validated, one row per claim; quarantine for rejects';
CREATE SCHEMA IF NOT EXISTS gold    COMMENT 'Business-level tables for BI';

-- managed volume for the landing zone: /Volumes/rx_lakehouse_dev/landing/files/...
CREATE VOLUME IF NOT EXISTS landing.files
  COMMENT 'rx_claims/<day>/*.json, ndc/*.csv, pharmacies/*.csv';

-- Auto Loader checkpoints live next to the layer they feed
CREATE VOLUME IF NOT EXISTS bronze._checkpoints
  COMMENT 'Streaming checkpoints - do not delete';

-- ---------------------------------------------------------------------------
-- Access
--   data_engineers : build and fix everything
--   rx-lakehouse-sp: the service principal the prod job runs as
--   analysts       : read gold only (silver holds member-level claim rows)
-- ---------------------------------------------------------------------------
GRANT USE CATALOG ON CATALOG rx_lakehouse_dev TO `data_engineers`;
GRANT ALL PRIVILEGES ON SCHEMA landing TO `data_engineers`;
GRANT ALL PRIVILEGES ON SCHEMA bronze  TO `data_engineers`;
GRANT ALL PRIVILEGES ON SCHEMA silver  TO `data_engineers`;
GRANT ALL PRIVILEGES ON SCHEMA gold    TO `data_engineers`;

GRANT USE CATALOG ON CATALOG rx_lakehouse_dev TO `rx-lakehouse-sp`;
GRANT USE SCHEMA, READ VOLUME, WRITE VOLUME ON SCHEMA landing TO `rx-lakehouse-sp`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY, READ VOLUME, WRITE VOLUME
  ON SCHEMA bronze TO `rx-lakehouse-sp`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA silver TO `rx-lakehouse-sp`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA gold   TO `rx-lakehouse-sp`;

GRANT USE CATALOG ON CATALOG rx_lakehouse_dev TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `analysts`;
