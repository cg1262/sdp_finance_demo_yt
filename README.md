# sdp-finance-demo

Data quality in Lakeflow Spark Declarative Pipelines (formerly Delta Live Tables), shown on
fake card transactions. Companion code for a YouTube deep dive.

All data here is made up. Run it on your own workspace, not on production systems.

## What it shows

- Bronze, silver and gold as three catalogs with an environment on the end (`bronze_dev`,
  `silver_dev`, `gold_dev`), one schema `card_demo`
- Auto Loader landing raw JSON into a bronze streaming table
- Row rules on silver: four that drop the row and one that only warns
- A quarantine table built from the same rules, with the reason each row failed
- A gold materialized view of charges, refunds and net sales by category and month
- Two checks on whole tables: no duplicate transaction ids (warn) and nothing lost between
  bronze and silver plus quarantine (fail)
- The same rules again with DQX
- Merchant history with SCD Type 2 (`scd2/` folder)

Every file comes in SQL and Python where it makes sense. Pick one per pipeline, not both,
because they define the same tables.

## Files

1. `00_make_fake_card_transactions.py`: notebook. Creates the schemas and a volume, then
   lands one batch of fake transactions as JSON. Run with `batch = 1`, later with `batch = 2`.
2. `01_pipeline_card_quality.sql`: pipeline source file. Bronze, silver, quarantine, gold and
   the two checks.
3. `01_pipeline_card_quality.py`: the same pipeline in Python. The rules live in one
   dictionary that drives both silver and quarantine.
4. `02_dqx_checks.py`: notebook. The same rules written as DQX checks in YAML.
5. `scd2/`: merchant history. See `scd2/README.md`.

## The environment setting

Every catalog name ends with an environment, so one workspace can hold `bronze_dev`,
`silver_dev` and `gold_dev` next to test or prod copies. It is `dev` unless you change it,
and it has to match everywhere:

| Where | How it is set |
|---|---|
| The notebooks (`00_`, `02_` and `scd2/00_`) | The `environment` widget, default `dev` |
| The Python pipeline files | The pipeline configuration key `environment`, default `dev` |
| The SQL pipeline files | The pipeline parameter `environment`, which you must set |

The SQL files read it with the parameter marker `:environment`, so set `environment` = `dev`
under Parameters in the pipeline settings, not under Configuration. A SQL pipeline with no
value for it fails at update time. Table names built from the parameter are wrapped in
`IDENTIFIER()`, for example `IDENTIFIER('bronze_' || :environment || '.card_demo.x')`.
The older `${environment}` form still runs but shows a deprecation warning.

## Run order

1. Run `00_make_fake_card_transactions` with `batch = 1`.
2. Create a pipeline (serverless) with `01_pipeline_card_quality.sql` or `.py` as its source.
   For the SQL file, add the pipeline parameter `environment` with the value `dev`.
   The `bronze_dev`, `silver_dev` and `gold_dev` catalogs must already exist and you need
   permission to create schemas in them, or change the catalog names in the files to ones
   you own.
3. Run the pipeline. Check the counts below.
4. Run `00_make_fake_card_transactions` with `batch = 2`, then run the pipeline again. It reads
   only the new file.
5. Optional: run `02_dqx_checks`.

## The five planted problems (in every batch)

| # | Problem | What catches it |
|---|---|---|
| 1 | A charge with no account | `has_account` drops it |
| 2 | A refund whose original amount came through negative | `original_not_negative` and `refund_within_original` drop it |
| 3 | A $4,000.00 refund against a $40.00 charge (cents sent as dollars) | `refund_within_original` drops it |
| 4 | A transaction dated 2062 | `transaction_not_in_future` warns, row stays |
| 5 | The same transaction twice | `check_one_row_per_transaction` warns |

## Expected counts with the defaults

| | After batch 1 | After batch 2 |
|---|---|---|
| bronze | 2,005 | 3,010 |
| silver | 2,002 | 3,004 |
| quarantine | 3 | 6 |
| has_account failures | 1 | 2 |
| amount_not_negative failures | 0 | 0 |
| original_not_negative failures | 1 | 2 |
| refund_within_original failures | 2 | 4 |
| transaction_not_in_future warnings | 1 | 2 |
| duplicate_keys | 1 | 2 |
| check_nothing_lost | passes | passes |

Rule failures add up to more than the quarantine count because the flipped refund breaks
two rules at once. The pipeline UI shows per-run numbers, so on the second run expect the
batch 2 half of each figure.

If the $4,000.00 refund had reached gold, June 2026 Electronics would show net sales of
$1,163.38 instead of $5,163.38, and a refund rate of 78% instead of 2.2%.

## Notes

- Every rule wraps nullable columns in `coalesce`, so each one is a clean true or false.
  `NOT` of NULL is still NULL, so a rule that comes out NULL never matches the quarantine
  filter, and a dropped row could disappear from both tables.
- `refund_within_original` lets a refund with no `original_amount` through. Add a separate
  rule if your source should never send that.
- A `FAIL UPDATE` check does not stop gold from refreshing in the same run, because gold does
  not depend on it. To make a failed check block the dashboard tables, put gold in a second
  pipeline and chain the two in a job.
- Serverless runs with ANSI mode on, so the code uses `try_to_timestamp`, which returns NULL
  instead of failing on a bad date.

## License

Apache 2.0. See `LICENSE`.
