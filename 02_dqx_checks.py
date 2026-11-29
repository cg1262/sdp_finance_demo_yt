# Databricks notebook source
# MAGIC %md
# MAGIC # Step 2: the same rules with DQX
# MAGIC
# MAGIC DQX is a free Databricks Labs library (not an official, supported product).
# MAGIC It works on any Spark DataFrame, inside or outside a pipeline.
# MAGIC
# MAGIC What it adds on top of expectations:
# MAGIC - the reason a row failed, written on the row itself
# MAGIC - error vs warning levels per rule
# MAGIC - rules kept in YAML (or a table), so one set of rules can serve every card program or region
# MAGIC - a profiler that suggests starting rules from your data
# MAGIC
# MAGIC Checked against the DQX docs on Nov 17, 2026 (docs show v0.17). Run the install cell first.
# MAGIC Run the pipeline on batch 1 before this, so the bronze table exists.

# COMMAND ----------

# MAGIC %pip install databricks-labs-dqx
# MAGIC %restart_python

# COMMAND ----------

# The environment is added to each catalog name: bronze_dev, silver_dev, gold_dev
dbutils.widgets.text("environment", "dev")
dbutils.widgets.text("bronze_catalog", "bronze")
dbutils.widgets.text("silver_catalog", "silver")
dbutils.widgets.text("schema", "card_demo")
environment = dbutils.widgets.get("environment")
bronze_catalog = dbutils.widgets.get("bronze_catalog")
silver_catalog = dbutils.widgets.get("silver_catalog")
schema = dbutils.widgets.get("schema")

source_table = f"{bronze_catalog}_{environment}.{schema}.card_transactions_bronze"
valid_table = f"{silver_catalog}_{environment}.{schema}.card_transactions_dqx_valid"
quarantine_table = f"{silver_catalog}_{environment}.{schema}.card_transactions_dqx_quarantine"

# COMMAND ----------

import yaml
from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.engine import DQEngine

dq_engine = DQEngine(WorkspaceClient())

# COMMAND ----------

# MAGIC %md ## The rules, in plain YAML
# MAGIC `error` rows go to quarantine. `warn` rows stay in, flagged.

# COMMAND ----------

checks = yaml.safe_load("""
- name: has_account
  criticality: error
  check:
    function: is_not_null
    arguments:
      column: account_id

- name: amount_not_negative
  criticality: error
  check:
    function: is_not_less_than
    arguments:
      column: amount
      limit: 0

- name: original_not_negative
  criticality: error
  check:
    function: is_not_less_than
    arguments:
      column: original_amount
      limit: 0

- criticality: error
  check:
    function: sql_expression
    arguments:
      expression: coalesce(amount, 0) <= coalesce(original_amount, amount, 0)
      msg: refund bigger than the original charge
      name: refund_within_original

- criticality: warn
  check:
    function: sql_expression
    arguments:
      expression: try_to_timestamp(transaction_at) <= current_timestamp()
      msg: transaction date is in the future
      name: transaction_not_in_future
""")

# Catch typos in the rules before running them; any problem shows up here
print(DQEngine.validate_checks(checks))

# COMMAND ----------

# MAGIC %md ## Run the rules and split good rows from bad rows

# COMMAND ----------

transactions = spark.read.table(source_table)

valid_df, quarantine_df = dq_engine.apply_checks_by_metadata_and_split(transactions, checks)

# After batch 1 this should match the pipeline: 2,002 valid and 3 quarantined
print("valid rows:", valid_df.count(), "| quarantined rows:", quarantine_df.count())

# Each quarantined row carries the reason it failed. Check the column names on your
# version (the docs show _errors and _warnings).
display(quarantine_df)

# COMMAND ----------

(valid_df.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(valid_table))
(quarantine_df.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(quarantine_table))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional: one call that reads, checks and saves
# MAGIC Handy in a scheduled job. Same rules, no extra code.

# COMMAND ----------

from databricks.labs.dqx.config import InputConfig, OutputConfig

dq_engine.apply_checks_by_metadata_and_save_in_table(
    checks=checks,
    input_config=InputConfig(location=source_table),
    output_config=OutputConfig(location=valid_table, mode="overwrite"),
    quarantine_config=OutputConfig(location=quarantine_table, mode="overwrite"),
)
