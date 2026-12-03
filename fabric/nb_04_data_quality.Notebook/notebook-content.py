# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "8874b14a-aba3-4cae-8d8a-13bc774bf3a7",
# META       "default_lakehouse_name": "lh_fraudlens",
# META       "default_lakehouse_workspace_id": "d036cc82-80cb-4460-b70d-6b4073319cd3",
# META       "known_lakehouses": [
# META         {
# META           "id": "8874b14a-aba3-4cae-8d8a-13bc774bf3a7"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Data quality checks
# Runs automated checks across Bronze, Silver and Gold, logs every result to `gold.dq_results`, and fails the run if any check fails (so the pipeline stops instead of publishing bad data).

# MARKDOWN ********************

# ### Step 1: Load the tables and set up the check helper
# Read one table from each layer. The `check()` function records each result as PASS or FAIL in a list, so later cells just call it.

# CELL ********************

# Cell 1: Load tables and define the helper
from pyspark.sql import functions as F
import datetime

df_bronze = spark.table("bronze.transactions")
df_silver = spark.table("silver.transactions")
df_fact   = spark.table("gold.fact_transactions")

results = []

def check(name, layer, actual, expected=0):
    status = "PASS" if actual == expected else "FAIL"
    results.append((name, layer, status, int(actual), int(expected)))
    print(f"{status}  {name}: actual={int(actual)}, expected={int(expected)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 2: Row counts across layers
# No rows should be lost between layers: Bronze, Silver and the Gold fact table must all have the same row count.

# CELL ********************

# Cell 2: Row count reconciliation
n_bronze = df_bronze.count()
n_silver = df_silver.count()
n_fact   = df_fact.count()

check("row_count_bronze_vs_silver",    "silver", n_silver, n_bronze)
check("row_count_silver_vs_gold_fact", "gold",   n_fact,   n_silver)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 3: Silver data integrity
# Check for duplicate transaction IDs, missing timestamps and invalid amounts.

# CELL ********************

# Cell 3: Silver integrity checks
check("silver_duplicate_trans_num", "silver",
      n_silver - df_silver.select("trans_num").distinct().count())

check("silver_null_timestamp", "silver",
      df_silver.filter(F.col("trans_ts").isNull()).count())

check("silver_non_positive_amount", "silver",
      df_silver.filter(F.col("amt") <= 0).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 4: Fraud count is preserved end to end
# The number of fraud transactions in the Gold fact table must match the raw Bronze data. Bronze stores `is_fraud` as text, so we compare against the string "1".

# CELL ********************

# Cell 4: Fraud totals reconcile
fraud_bronze = df_bronze.filter(F.col("is_fraud") == "1").count()
fraud_fact   = df_fact.agg(F.sum("is_fraud")).first()[0]

check("fraud_count_bronze_vs_fact", "gold", fraud_fact, fraud_bronze)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 5: Star schema key integrity
# For each dimension key, check that the fact table has no null keys and no orphan keys (keys with no matching dimension row), and that the dimension has no duplicate keys.

# CELL ********************

# Cell 5: Key checks for all five dimensions
dims = {
    "card_key":     "gold.dim_card",
    "merchant_key": "gold.dim_merchant",
    "category_key": "gold.dim_category",
    "location_key": "gold.dim_location",
    "date_key":     "gold.dim_date",
}

for key, table in dims.items():
    df_dim = spark.table(table)
    dim_name = table.split(".")[1]

    check(f"fact_null_{key}", "gold",
          df_fact.filter(F.col(key).isNull()).count())

    check(f"fact_orphan_{key}", "gold",
          df_fact.join(df_dim, key, "left_anti").count())

    check(f"{dim_name}_duplicate_{key}", "gold",
          df_dim.count() - df_dim.select(key).distinct().count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 6: Save the results
# Write all check results to `gold.dq_results` with a run timestamp, appending so we keep a history of runs.

# CELL ********************

# Cell 6: Store the results
run_ts = datetime.datetime.now()
rows = [(r[0], r[1], r[2], r[3], r[4], run_ts) for r in results]

df_dq = spark.createDataFrame(
    rows, ["check_name", "layer", "status", "actual", "expected", "run_ts"])

df_dq.write.format("delta").mode("append").saveAsTable("gold.dq_results")

display(df_dq.orderBy("status", "check_name"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 7: Fail the run if any check failed
# If any check failed, raise an error. In the pipeline, this turns the notebook activity red and stops downstream steps.

# CELL ********************

# Cell 7: Final pass/fail gate
failed = [r[0] for r in results if r[2] == "FAIL"]

if failed:
    raise Exception(f"Data quality checks failed: {failed}")

print(f"All {len(results)} checks passed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
