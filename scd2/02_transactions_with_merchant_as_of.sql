-- Optional: join each card transaction to the merchant AS IT WAS when the card was swiped.
--
-- This reads silver_<environment>.card_demo.card_transactions_silver from the main demo, so run the main
-- pipeline first. Put this file in the same pipeline as the SCD2 file. It uses the same
-- pipeline parameter environment (dev) as the other SQL files.
--
-- Why it matters: Summit Outfitters moved from Sporting goods to Apparel on Apr 15, 2026.
-- Joined to the CURRENT merchant, every Summit sale since January counts as Apparel.
-- Joined AS OF the transaction time, sales before Apr 15 stay in Sporting goods.
-- (Each fake transaction also carries the category the network sent at the time,
-- so you can compare the two.)
--
-- Rule for "as of a time T": __START_AT <= T and (__END_AT > T or __END_AT is null).

CREATE OR REFRESH MATERIALIZED VIEW IDENTIFIER('gold_' || :environment || '.card_demo.transactions_with_merchant_as_of')
COMMENT 'Card transactions with the merchant name, category and status that applied at the time'
AS SELECT
  t.transaction_id,
  t.transaction_at,
  t.transaction_type,
  t.amount,
  t.merchant_id,
  t.merchant_category    AS category_on_transaction,
  h.merchant_name        AS merchant_name_at_the_time,
  h.merchant_category    AS category_at_the_time,
  h.closed_date,
  -- a charge after the merchant closed is worth a look (a terminal nobody switched off)
  coalesce(t.transaction_type = 'charge' AND to_date(t.transaction_at) > h.closed_date, false)
    AS charged_after_closure
FROM IDENTIFIER('silver_' || :environment || '.card_demo.card_transactions_silver') t
LEFT JOIN IDENTIFIER('silver_' || :environment || '.card_demo.dim_merchant_history') h
  ON  t.merchant_id = h.merchant_id
  AND t.transaction_at >= h.__START_AT
  AND (t.transaction_at < h.__END_AT OR h.__END_AT IS NULL);
