# Lakeflow Spark Declarative Pipeline: merchant history with SCD Type 2, Python version
#
# Same tables as 01_pipeline_merchant_scd2.sql. Use one or the other in a pipeline, not both.
#
# Setup in the pipeline settings:
#   * Serverless on
#   * Optional configuration keys: environment (default dev), and merchants_path if you
#     landed the files somewhere else

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# The environment picks the catalogs: bronze_dev, silver_dev, gold_dev. It must match the
# environment widget in the step 0 notebook. Set the configuration key to change it.
environment = spark.conf.get("environment", "dev")

merchants_path = spark.conf.get(
    "merchants_path", f"/Volumes/bronze_{environment}/card_demo/raw/merchants"
)


# Bronze: merchant records exactly as they arrived
@dp.table(
    name=f"bronze_{environment}.card_demo.merchants_bronze",
    comment="Raw merchant feed records exactly as they arrived",
)
def merchants_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option(
            "cloudFiles.schemaHints",
            "mcc STRING, opening_date STRING, closed_date STRING, last_updated STRING",
        )
        .load(merchants_path)
        .select(
            "*",
            F.col("_metadata.file_path").alias("__source_file"),
            F.current_timestamp().alias("__ingested_at"),
        )
    )


# Clean up types before the history step (not saved, just feeds the flow)
@dp.temporary_view(name="merchant_changes")
def merchant_changes():
    return (
        spark.readStream.table(f"bronze_{environment}.card_demo.merchants_bronze")
        .where("merchant_id IS NOT NULL")
        .select(
            "merchant_id",
            "merchant_name",
            "mcc",
            "merchant_category",
            "city",
            F.col("opening_date").cast("date").alias("opening_date"),
            F.col("closed_date").cast("date").alias("closed_date"),
            "phone_number",
            F.col("last_updated").cast("timestamp").alias("last_updated"),
        )
    )


# Silver: the history table, filled by AUTO CDC
dp.create_streaming_table(
    name=f"silver_{environment}.card_demo.dim_merchant_history",
    comment="Every version of every merchant. Current version has __END_AT IS NULL",
)

dp.create_auto_cdc_flow(
    target=f"silver_{environment}.card_demo.dim_merchant_history",
    source="merchant_changes",
    keys=["merchant_id"],
    sequence_by="last_updated",
    stored_as_scd_type=2,
    # only these columns create a new version; others are updated on the current row
    track_history_column_list=["merchant_name", "mcc", "merchant_category", "closed_date"],
)


# Gold: one row per merchant, as it is today
@dp.materialized_view(
    name=f"gold_{environment}.card_demo.dim_merchant_current",
    comment="One row per merchant with its current name, category and status",
)
def dim_merchant_current():
    return (
        spark.read.table(f"silver_{environment}.card_demo.dim_merchant_history")
        .where("__END_AT IS NULL")
        .select(
            "merchant_id",
            "merchant_name",
            "mcc",
            "merchant_category",
            "city",
            "opening_date",
            "closed_date",
            F.col("closed_date").isNull().alias("is_open"),
            "phone_number",
            F.col("__START_AT").alias("__effective_from"),
        )
    )


# Gold: the full history with effective dates and an is_current flag
@dp.materialized_view(
    name=f"gold_{environment}.card_demo.dim_merchant_history_flagged",
    comment="Every version of every merchant, with effective dates and an is_current flag",
)
def dim_merchant_history_flagged():
    return spark.read.table(f"silver_{environment}.card_demo.dim_merchant_history").select(
        "merchant_id",
        "merchant_name",
        "mcc",
        "merchant_category",
        "city",
        "opening_date",
        "closed_date",
        "phone_number",
        F.col("__START_AT").alias("__effective_from"),
        F.col("__END_AT").alias("__effective_to"),
        F.col("__END_AT").isNull().alias("__is_current"),
    )
