# Data quality pipeline for card transactions (fake data).
# Python version of 01_pipeline_card_quality.sql. Same tables, same rules.
# Use one or the other in a pipeline, not both.
#
# Pipeline settings: serverless on. Optional configuration keys: environment (default
# dev), and source_path if you landed the files somewhere other than the default below.
#
# Columns the pipeline adds itself start with two underscores (__source_file,
# __ingested_at) so nobody mistakes them for fields the card network sent.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# The environment picks the catalogs: bronze_dev, silver_dev, gold_dev. It must match the
# environment widget in the step 0 notebook. Set the configuration key to change it.
environment = spark.conf.get("environment", "dev")

source_path = spark.conf.get(
    "source_path", f"/Volumes/bronze_{environment}/card_demo/raw/card_transactions"
)


@dp.table(
    name=f"bronze_{environment}.card_demo.card_transactions_bronze",
    comment="Raw card transactions exactly as they arrived",
)
def card_transactions_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaHints",
                "amount DECIMAL(12,2), original_amount DECIMAL(12,2), transaction_at STRING")
        .load(source_path)
        .select(
            "*",
            F.col("_metadata.file_path").alias("__source_file"),
            F.current_timestamp().alias("__ingested_at"),
        )
    )


# One dictionary drives silver and quarantine, so the two can never drift apart.
# Every rule wraps nullable columns in coalesce, so each one is a clean true or false.
# NOT of NULL is still NULL, so a rule that comes out NULL would never match the
# quarantine filter, and a dropped row could vanish from both tables.
HARD_RULES = {
    "has_account": "account_id IS NOT NULL",
    "amount_not_negative": "coalesce(amount, 0) >= 0",
    "original_not_negative": "coalesce(original_amount, 0) >= 0",
    "refund_within_original":
        "coalesce(amount, 0) <= coalesce(original_amount, amount, 0)",
}


@dp.table(
    name=f"silver_{environment}.card_demo.card_transactions_silver",
    comment="Card transactions that passed the hard rules",
)
@dp.expect_all_or_drop(HARD_RULES)
@dp.expect("transaction_not_in_future", "transaction_at <= current_timestamp()")
def card_transactions_silver():
    return (
        spark.readStream.table(f"bronze_{environment}.card_demo.card_transactions_bronze")
        .select(
            "transaction_id", "parent_transaction_id", "account_id",
            "merchant_id", "merchant_name", "mcc", "merchant_category",
            "transaction_type", "amount", "original_amount", "currency",
            F.expr("try_to_timestamp(transaction_at)").alias("transaction_at"),
            "__source_file", "__ingested_at",
        )
    )


QUARANTINE_FILTER = "NOT ({})".format(
    " AND ".join(f"({rule})" for rule in HARD_RULES.values())
)


@dp.table(
    name=f"silver_{environment}.card_demo.card_transactions_quarantine",
    comment="Transactions that broke a hard rule, with the reason",
)
def card_transactions_quarantine():
    reasons = [
        F.when(~F.expr(rule), F.lit(name))
        for name, rule in HARD_RULES.items()
    ]
    return (
        spark.readStream.table(f"bronze_{environment}.card_demo.card_transactions_bronze")
        .where(QUARANTINE_FILTER)
        .withColumn("failed_rules", F.concat_ws(", ", *reasons))
    )


@dp.materialized_view(
    name=f"gold_{environment}.card_demo.category_monthly_sales",
    comment="Charges, refunds and net sales by merchant category and month",
)
def category_monthly_sales():
    is_charge = F.col("transaction_type") == "charge"
    is_refund = F.col("transaction_type") == "refund"
    return (
        spark.read.table(f"silver_{environment}.card_demo.card_transactions_silver")
        .withColumn("transaction_month",
                    F.to_date(F.date_trunc("MONTH", "transaction_at")))
        .groupBy("merchant_category", "transaction_month")
        .agg(
            F.sum(F.when(is_charge, F.col("amount")).otherwise(0)).alias("charges"),
            F.sum(F.when(is_refund, F.col("amount")).otherwise(0)).alias("refunds"),
        )
        .withColumn("net_sales", F.col("charges") - F.col("refunds"))
        .withColumn("refund_rate_pct",
                    F.expr("round(100 * refunds / nullif(charges, 0), 1)"))
    )


@dp.materialized_view(
    name=f"gold_{environment}.card_demo.check_one_row_per_transaction",
    private=True,
)
@dp.expect("one_row_per_transaction", "duplicate_keys = 0")
def check_one_row_per_transaction():
    return (
        spark.read.table(f"silver_{environment}.card_demo.card_transactions_silver")
        .groupBy("transaction_id")
        .agg(F.count("*").alias("copies"))
        .where("copies > 1")
        .agg(F.count("*").alias("duplicate_keys"))
    )


@dp.materialized_view(
    name=f"gold_{environment}.card_demo.check_nothing_lost",
    private=True,
)
@dp.expect_or_fail("bronze_equals_silver_plus_quarantine",
                   "bronze_rows = silver_rows + quarantine_rows")
def check_nothing_lost():
    # agg(count) keeps this a lazy DataFrame. Never call .count() inside a pipeline
    # function: it runs a query while the graph is still being built.
    def row_count(table, alias):
        return spark.read.table(table).agg(F.count("*").alias(alias))

    return (
        row_count(f"bronze_{environment}.card_demo.card_transactions_bronze", "bronze_rows")
        .crossJoin(row_count(f"silver_{environment}.card_demo.card_transactions_silver", "silver_rows"))
        .crossJoin(row_count(f"silver_{environment}.card_demo.card_transactions_quarantine",
                             "quarantine_rows"))
    )
