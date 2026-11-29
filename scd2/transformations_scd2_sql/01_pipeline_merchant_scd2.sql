-- Lakeflow Spark Declarative Pipeline: merchant history with SCD Type 2 (fake data)
--
-- Setup in the pipeline settings:
--   * Serverless on
--   * Pipeline parameter  environment = dev  (under Parameters in the pipeline settings,
--     not Configuration). Use the same value as the environment widget in step 0.
--     It picks the catalogs: bronze_dev, silver_dev, gold_dev.
--   * Run scd2/00_make_fake_merchants first so the landing folder exists
--
-- Table names are built from the parameter, so each one is wrapped in IDENTIFIER().
-- With environment = dev, IDENTIFIER('bronze_' || :environment || '.card_demo.x')
-- is the table bronze_dev.card_demo.x.
--
-- You can add this file to the main demo pipeline as another source file, or make a new
-- pipeline for it. Use this SQL file OR the Python version, not both: they define the same tables.
--
-- Naming: columns the pipeline adds start with two underscores. AUTO CDC adds
-- __START_AT and __END_AT itself; the gold views rename them to __effective_from
-- and __effective_to.

-- ---------------------------------------------------------------------------
-- Bronze: merchant records exactly as they arrived, one row per feed record.
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE IDENTIFIER('bronze_' || :environment || '.card_demo.merchants_bronze')
COMMENT 'Raw merchant feed records exactly as they arrived'
AS SELECT
  *,
  _metadata.file_path AS __source_file,
  current_timestamp() AS __ingested_at
FROM STREAM read_files(
  '/Volumes/bronze_' || :environment || '/card_demo/raw/merchants',
  format => 'json',
  schemaHints => 'mcc STRING, opening_date STRING, closed_date STRING, last_updated STRING'
);

-- ---------------------------------------------------------------------------
-- Clean up types before the history step. A temporary view is enough here:
-- it is not saved anywhere, it just feeds the flow below.
-- ---------------------------------------------------------------------------
CREATE TEMPORARY VIEW merchant_changes AS
SELECT
  merchant_id,
  merchant_name,
  mcc,
  merchant_category,
  city,
  CAST(opening_date AS DATE)      AS opening_date,
  CAST(closed_date AS DATE)       AS closed_date,
  phone_number,
  CAST(last_updated AS TIMESTAMP) AS last_updated
FROM STREAM(IDENTIFIER('bronze_' || :environment || '.card_demo.merchants_bronze'))
WHERE merchant_id IS NOT NULL;

-- ---------------------------------------------------------------------------
-- Silver: the history table. Declare it empty, then let AUTO CDC fill it.
--
--   KEYS              = what identifies one merchant
--   SEQUENCE BY       = which version is newer (last_updated), so late files land in order
--   STORED AS SCD TYPE 2 = keep every version, with __START_AT and __END_AT
--   TRACK HISTORY ON  = only these columns create a new version. Any other column
--                       (phone number, city) is just updated on the current row.
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE IDENTIFIER('silver_' || :environment || '.card_demo.dim_merchant_history')
COMMENT 'Every version of every merchant. Current version has __END_AT IS NULL';

CREATE FLOW merchant_history_flow AS AUTO CDC INTO IDENTIFIER('silver_' || :environment || '.card_demo.dim_merchant_history')
FROM STREAM(merchant_changes)
KEYS (merchant_id)
SEQUENCE BY last_updated
STORED AS SCD TYPE 2
TRACK HISTORY ON merchant_name, mcc, merchant_category, closed_date;

-- ---------------------------------------------------------------------------
-- Gold: one row per merchant, as it is today. This is what most reports join to.
-- ---------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW IDENTIFIER('gold_' || :environment || '.card_demo.dim_merchant_current')
COMMENT 'One row per merchant with its current name, category and status'
AS SELECT
  merchant_id,
  merchant_name,
  mcc,
  merchant_category,
  city,
  opening_date,
  closed_date,
  closed_date IS NULL AS is_open,
  phone_number,
  __START_AT AS __effective_from
FROM IDENTIFIER('silver_' || :environment || '.card_demo.dim_merchant_history')
WHERE __END_AT IS NULL;

-- ---------------------------------------------------------------------------
-- Gold: the full history with a yes/no "is this the current version" flag,
-- for people who prefer a flag to checking __END_AT.
-- ---------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW IDENTIFIER('gold_' || :environment || '.card_demo.dim_merchant_history_flagged')
COMMENT 'Every version of every merchant, with effective dates and an is_current flag'
AS SELECT
  merchant_id,
  merchant_name,
  mcc,
  merchant_category,
  city,
  opening_date,
  closed_date,
  phone_number,
  __START_AT        AS __effective_from,
  __END_AT          AS __effective_to,
  __END_AT IS NULL  AS __is_current
FROM IDENTIFIER('silver_' || :environment || '.card_demo.dim_merchant_history');
