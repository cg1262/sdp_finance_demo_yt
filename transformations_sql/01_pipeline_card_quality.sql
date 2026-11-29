-- Lakeflow Spark Declarative Pipeline: fake card transactions, bronze to silver to gold
--
-- Setup in the pipeline settings:
--   * Serverless on
--   * Pipeline parameter  environment = dev  (under Parameters in the pipeline settings,
--     not Configuration). Use the same value as the environment widget in step 0.
--     It picks the catalogs: bronze_dev, silver_dev, gold_dev.
--   * Source code: this file only (use 01_pipeline_card_quality.py instead if you want Python,
--     not both in the same pipeline, because they define the same tables)
--   * Run 00_make_fake_card_transactions first so the schemas and the landing volume exist
--
-- Table names are built from the parameter, so each one is wrapped in IDENTIFIER().
-- With environment = dev, IDENTIFIER('bronze_' || :environment || '.card_demo.x')
-- is the table bronze_dev.card_demo.x.
--
-- Talking point: you describe the tables you want. The pipeline works out the order,
-- only reads new files, and records how many rows passed or failed each rule.
--
-- Naming: columns the pipeline adds itself start with two underscores (__source_file,
-- __ingested_at) so nobody mistakes them for fields the card network sent.

-- ---------------------------------------------------------------------------
-- Bronze: land the raw JSON as is. No cleanup, so we can always go back to it.
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE IDENTIFIER('bronze_' || :environment || '.card_demo.card_transactions_bronze')
COMMENT 'Raw card transactions exactly as they arrived'
AS SELECT
  *,
  _metadata.file_path AS __source_file,
  current_timestamp() AS __ingested_at
FROM STREAM read_files(
  '/Volumes/bronze_' || :environment || '/card_demo/raw/card_transactions',
  format => 'json',
  schemaHints => 'amount DECIMAL(12,2), original_amount DECIMAL(12,2), transaction_at STRING'
);

-- ---------------------------------------------------------------------------
-- Silver: the same rows, with the rules written down next to the table.
--   DROP ROW    = keep it out of silver (it goes to quarantine below)
--   no action   = keep the row, just count it as a warning
--   FAIL UPDATE = stop the whole run (save this for "never ever" rules)
--
-- Every rule wraps nullable columns in coalesce, so each one is a clean true or false.
-- NOT of NULL is still NULL, so a rule that comes out NULL would never match the
-- quarantine filter below, and a dropped row could vanish from both tables.
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE IDENTIFIER('silver_' || :environment || '.card_demo.card_transactions_silver') (
  CONSTRAINT has_account             EXPECT (account_id IS NOT NULL)                                          ON VIOLATION DROP ROW,
  CONSTRAINT amount_not_negative     EXPECT (coalesce(amount, 0) >= 0)                                        ON VIOLATION DROP ROW,
  CONSTRAINT original_not_negative   EXPECT (coalesce(original_amount, 0) >= 0)                               ON VIOLATION DROP ROW,
  CONSTRAINT refund_within_original  EXPECT (coalesce(amount, 0) <= coalesce(original_amount, amount, 0))     ON VIOLATION DROP ROW,
  CONSTRAINT transaction_not_in_future EXPECT (transaction_at <= current_timestamp())
)
COMMENT 'Card transactions that passed the hard rules'
AS SELECT
  transaction_id,
  parent_transaction_id,
  account_id,
  merchant_id,
  merchant_name,
  mcc,
  merchant_category,
  transaction_type,
  amount,
  original_amount,
  currency,
  try_to_timestamp(transaction_at) AS transaction_at,
  __source_file,
  __ingested_at
FROM STREAM(IDENTIFIER('bronze_' || :environment || '.card_demo.card_transactions_bronze'));

-- ---------------------------------------------------------------------------
-- Quarantine: the rows silver dropped, with the reason, so someone can chase
-- them down instead of the row just disappearing.
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE IDENTIFIER('silver_' || :environment || '.card_demo.card_transactions_quarantine')
COMMENT 'Transactions that broke a hard rule, with the reason'
AS SELECT
  *,
  concat_ws(', ',
    CASE WHEN account_id IS NULL THEN 'missing account' END,
    CASE WHEN coalesce(amount, 0) < 0 THEN 'negative amount' END,
    CASE WHEN coalesce(original_amount, 0) < 0 THEN 'negative original amount' END,
    CASE WHEN coalesce(amount, 0) > coalesce(original_amount, amount, 0) THEN 'refund bigger than original' END
  ) AS failed_rules
FROM STREAM(IDENTIFIER('bronze_' || :environment || '.card_demo.card_transactions_bronze'))
WHERE account_id IS NULL
   OR coalesce(amount, 0) < 0
   OR coalesce(original_amount, 0) < 0
   OR coalesce(amount, 0) > coalesce(original_amount, amount, 0);

-- ---------------------------------------------------------------------------
-- Gold: what a Power BI or AI/BI dashboard would read.
-- ---------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW IDENTIFIER('gold_' || :environment || '.card_demo.category_monthly_sales')
COMMENT 'Charges, refunds and net sales by merchant category and month'
AS SELECT
  merchant_category,
  transaction_month,
  charges,
  refunds,
  charges - refunds AS net_sales,
  ROUND(100 * refunds / NULLIF(charges, 0), 1) AS refund_rate_pct
FROM (
  SELECT
    merchant_category,
    CAST(date_trunc('MONTH', transaction_at) AS DATE) AS transaction_month,
    SUM(CASE WHEN transaction_type = 'charge' THEN amount ELSE 0 END) AS charges,
    SUM(CASE WHEN transaction_type = 'refund' THEN amount ELSE 0 END) AS refunds
  FROM IDENTIFIER('silver_' || :environment || '.card_demo.card_transactions_silver')
  GROUP BY merchant_category, CAST(date_trunc('MONTH', transaction_at) AS DATE)
);

-- ---------------------------------------------------------------------------
-- Checks on the whole table, not one row at a time.
-- These are private: they run with the pipeline but do not show up in the catalog.
-- ---------------------------------------------------------------------------

-- The same transaction id more than once. A warning, not a drop:
-- this is what a replayed file looks like.
CREATE OR REFRESH PRIVATE MATERIALIZED VIEW IDENTIFIER('gold_' || :environment || '.card_demo.check_one_row_per_transaction') (
  CONSTRAINT one_row_per_transaction EXPECT (duplicate_keys = 0)
)
AS SELECT COUNT(*) AS duplicate_keys
FROM (
  SELECT transaction_id
  FROM IDENTIFIER('silver_' || :environment || '.card_demo.card_transactions_silver')
  GROUP BY transaction_id
  HAVING COUNT(*) > 1
);

-- Nothing gets lost: every bronze row is either in silver or in quarantine.
-- If this ever fails, the run stops. (It does not stop gold on its own. See the README.)
CREATE OR REFRESH PRIVATE MATERIALIZED VIEW IDENTIFIER('gold_' || :environment || '.card_demo.check_nothing_lost') (
  CONSTRAINT bronze_equals_silver_plus_quarantine
    EXPECT (bronze_rows = silver_rows + quarantine_rows) ON VIOLATION FAIL UPDATE
)
AS SELECT
  (SELECT COUNT(*) FROM IDENTIFIER('bronze_' || :environment || '.card_demo.card_transactions_bronze'))     AS bronze_rows,
  (SELECT COUNT(*) FROM IDENTIFIER('silver_' || :environment || '.card_demo.card_transactions_silver'))     AS silver_rows,
  (SELECT COUNT(*) FROM IDENTIFIER('silver_' || :environment || '.card_demo.card_transactions_quarantine')) AS quarantine_rows;
