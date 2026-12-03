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

# # Gold layer: star schema for analytics
# Reads `silver.transactions` and builds five dimension tables and one fact table in the `gold` schema, ready for the Power BI semantic model.

# MARKDOWN ********************

# ### Step 1: Read Silver and define a save helper
# Load the clean table and create a small function so every Gold table is written the same way.

# CELL ********************

# Cell 1: Read Silver and set up helpers
from pyspark.sql import functions as F, Window

df_silver = spark.table("silver.transactions")
print("Silver rows:", df_silver.count())

def save_gold(df, name):
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"gold.{name}"))
    print(f"gold.{name} rows:", spark.table(f"gold.{name}").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 2: dim_category
# One row per transaction category, with an integer surrogate key (`category_key`).

# CELL ********************

# Cell 2: Build dim_category
dim_category = (df_silver.select("category_name").distinct()
    .withColumn("category_key", F.row_number().over(Window.orderBy("category_name")))
    .select("category_key", "category_name"))

display(dim_category)
save_gold(dim_category, "dim_category")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 3: dim_merchant
# One row per merchant.

# CELL ********************

# Cell 3: Build dim_merchant
dim_merchant = (df_silver.select("merchant_name").distinct()
    .withColumn("merchant_key", F.row_number().over(Window.orderBy("merchant_name")))
    .select("merchant_key", "merchant_name"))

display(dim_merchant.limit(10))
save_gold(dim_merchant, "dim_merchant")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 4: dim_card
# One row per (hashed) card, with the cardholder's gender and job.

# CELL ********************

# Cell 4: Build dim_card
dim_card = (df_silver.groupBy("card_id")
    .agg(F.first("gender").alias("gender"), F.first("job").alias("job"))
    .withColumn("card_key", F.row_number().over(Window.orderBy("card_id")))
    .select("card_key", "card_id", "gender", "job"))

display(dim_card.limit(10))
save_gold(dim_card, "dim_card")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 5: dim_location
# One row per customer city, state and zip, with city population and coordinates (used for maps).

# CELL ********************

# Cell 5: Build dim_location
dim_location = (df_silver.groupBy("city", "state", "zip")
    .agg(F.max("city_pop").alias("city_pop"),
         F.round(F.avg("lat"), 4).alias("latitude"),
         F.round(F.avg("long"), 4).alias("longitude"))
    .withColumn("location_key", F.row_number().over(Window.orderBy("state", "city", "zip")))
    .select("location_key", "city", "state", "zip", "city_pop", "latitude", "longitude"))

display(dim_location.limit(10))
save_gold(dim_location, "dim_location")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 6: dim_date
# A calendar table with one row per day across the data range. Power BI needs this for time intelligence (month, quarter, MoM).

# CELL ********************

# Cell 6: Build dim_date
rng = df_silver.agg(F.min("trans_date").alias("mn"), F.max("trans_date").alias("mx")).collect()[0]

dim_date = (spark.sql(
        f"SELECT explode(sequence(to_date('{rng['mn']}'), to_date('{rng['mx']}'), interval 1 day)) AS date")
    .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year", F.year("date"))
    .withColumn("quarter", F.quarter("date"))
    .withColumn("month_number", F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMMM"))
    .withColumn("week_of_year", F.weekofyear("date"))
    .withColumn("day_name", F.date_format("date", "EEEE"))
    .withColumn("day_of_week", F.dayofweek("date"))
    .withColumn("is_weekend", F.when(F.dayofweek("date").isin(1, 7), 1).otherwise(0))
    .select("date_key", "date", "year", "quarter", "month_number", "month_name",
            "week_of_year", "day_name", "day_of_week", "is_weekend"))

display(dim_date.limit(10))
save_gold(dim_date, "dim_date")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 7: Attach dimension keys to the transactions
# Join Silver to each dimension to replace names with keys. Using inner joins, so if any join loses rows, the count will drop. 

# CELL ********************

# Cell 7: Join dimension keys
dim_card     = spark.table("gold.dim_card")
dim_merchant = spark.table("gold.dim_merchant")
dim_category = spark.table("gold.dim_category")
dim_location = spark.table("gold.dim_location")

df_keys = (df_silver
    .join(F.broadcast(dim_card.select("card_key", "card_id")), "card_id")
    .join(F.broadcast(dim_merchant.select("merchant_key", "merchant_name")), "merchant_name")
    .join(F.broadcast(dim_category.select("category_key", "category_name")), "category_name")
    .join(F.broadcast(dim_location.select("location_key", "city", "state", "zip")),
          ["city", "state", "zip"])
)

print("Silver rows:     ", df_silver.count())
print("After key joins: ", df_keys.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 8: Build and write fact_transactions
# Add the date key, then keep only keys, measures and a few useful attributes. Each row is one transaction.

# CELL ********************

# Cell 8: Build and save the fact table
fact_transactions = (df_keys
    .withColumn("date_key", F.date_format("trans_date", "yyyyMMdd").cast("int"))
    .select(
        "trans_num", "date_key", "card_key", "merchant_key", "category_key", "location_key",
        "trans_ts", "trans_hour", "is_night",
        "amt", "amount_band", "is_fraud",
        "age", "age_band", "distance_km", "merch_lat", "merch_long"))

save_gold(fact_transactions, "fact_transactions")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 9: Validate the star schema
# Checking totals, missing keys, and running a sample star-schema query (fraud rate by category) to prove the joins work.

# CELL ********************

# Cell 9: Validation
f = spark.table("gold.fact_transactions")

f.select(
    F.count("*").alias("rows"),
    F.sum("is_fraud").alias("fraud_txns"),
    F.round(F.sum(F.when(F.col("is_fraud") == 1, F.col("amt"))), 0).alias("fraud_loss"),
    *[F.sum(F.when(F.col(k).isNull(), 1).otherwise(0)).alias(f"null_{k}")
      for k in ["date_key", "card_key", "merchant_key", "category_key", "location_key"]]
).show(truncate=False)

(f.join(spark.table("gold.dim_category"), "category_key")
   .groupBy("category_name")
   .agg(F.count("*").alias("txns"),
        F.sum("is_fraud").alias("fraud_txns"),
        F.round(F.avg("is_fraud") * 100, 2).alias("fraud_rate_pct"))
   .orderBy(F.desc("fraud_rate_pct"))
   .show(truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
