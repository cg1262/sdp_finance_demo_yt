# SCD Type 2 example: keeping the history of merchants

All data here is made up. Run it on your own workspace, not on production systems.

Merchants do not change often, but when they do (a store is renamed, the card network
gives it a new category code, or it closes) you usually want two answers: what it looks
like today, and what it looked like when a given card was swiped. Slowly changing dimension
Type 2 (SCD2) keeps both by adding a new row for each change instead of overwriting the old one.

## Files

1. `00_make_fake_merchants.py`: notebook. Run with `batch = 1` for the first load of 12
   merchants. Later run with `batch = 2` to land only the changes: one rename, one category
   change, one closure, one phone number change and one new merchant.
2. `01_pipeline_merchant_scd2.sql`: pipeline source file (serverless). Builds bronze, the
   history table `silver_dev.card_demo.dim_merchant_history` with
   `AUTO CDC ... STORED AS SCD TYPE 2`, and two gold views. Set the pipeline configuration
   key `environment` to `dev` (see the main README).
3. `01_pipeline_merchant_scd2_python.py`: the same pipeline in Python. Use this or the SQL
   file, not both.
4. `02_transactions_with_merchant_as_of.sql`: optional. Joins the card transactions from the
   main demo to the merchant as it was at the time of each transaction.

Run order: step 0 with batch 1, run the pipeline, step 0 with batch 2, run the pipeline again.

## What the history table looks like

AUTO CDC adds two columns to `dim_merchant_history`:

| Column | Meaning |
|---|---|
| `__START_AT` | When this version started (the `last_updated` value that brought it in) |
| `__END_AT` | When this version stopped. Empty (NULL) for the current version |

There is no separate active flag column. A row is current when `__END_AT IS NULL`.
The view `dim_merchant_history_flagged` renames them to `__effective_from` and
`__effective_to` and adds `__is_current` if you prefer a flag.

After batch 2, Summit Outfitters has two rows:

| merchant_id | mcc | merchant_category | __START_AT | __END_AT |
|---|---|---|---|---|
| MER-1003 | 5941 | Sporting goods | 2025-12-01 08:00 | 2026-04-15 09:00 |
| MER-1003 | 5699 | Apparel | 2026-04-15 09:00 | NULL |

The old row's `__END_AT` equals the new row's `__START_AT`, so there are no gaps or overlaps.

`TRACK HISTORY ON merchant_name, mcc, merchant_category, closed_date` means only those
columns create a new version. The phone number change for Harbor Coffee Co. just updates its
current row, so it still has one row. Pick the columns your reports care about and leave the
rest out.

Expected after batch 2: 16 rows in `dim_merchant_history` (12 first load, 3 new versions,
1 new merchant), 3 of them with `__END_AT` filled in, and 13 rows in `dim_merchant_current`
(Velvet Petals shows `is_open = false`).

In the as of join, two June 2026 charges at Velvet Petals come back with
`charged_after_closure = true`. Joined to the current merchant instead, Summit Outfitters'
105 transactions before Apr 15 (net $11,406.21) would all count as Apparel.

## Querying it

The queries below use the default `dev` environment.

Today's version of every merchant (or just read `dim_merchant_current`):

```sql
SELECT * FROM silver_dev.card_demo.dim_merchant_history WHERE __END_AT IS NULL;
```

Every version of one merchant:

```sql
SELECT merchant_name, mcc, merchant_category, closed_date, __START_AT, __END_AT
FROM silver_dev.card_demo.dim_merchant_history
WHERE merchant_id = 'MER-1003'
ORDER BY __START_AT;
```

What merchants looked like at a given time (start included, end not included):

```sql
SELECT *
FROM silver_dev.card_demo.dim_merchant_history
WHERE __START_AT <= TIMESTAMP'2026-03-01'
  AND (__END_AT > TIMESTAMP'2026-03-01' OR __END_AT IS NULL);
```

## Using it with your own data

- Key on the merchant id and sequence by the feed's last updated time. The sequence column is
  how the pipeline knows which version is newer, even if files arrive late or out of order.
- The example assumes each new file holds only merchants that changed. If your feed lands
  the full list every time instead, look at `AUTO CDC ... FROM SNAPSHOT` (SQL, needs
  Databricks Runtime 18.3 or later) or `create_auto_cdc_from_snapshot_flow` in Python, which
  compares each full export to the last one and works out the changes for you.
- Once the history table holds real history, protect it from a full refresh, which rebuilds
  it from whatever files are still in the landing folder. Adding
  `TBLPROPERTIES ('pipelines.reset.allowed' = 'false')` to the table does that.
