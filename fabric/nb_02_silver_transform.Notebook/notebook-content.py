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

# # **Silver layer: clean and enrich transactions**
# Reads `bronze.transactions` (raw strings), fixes data types, removes duplicates, masks personal data, adds analysis features, and writes `silver.transactions`.


# MARKDOWN ********************

# ## Step 1: Read the Bronze table
# 


# CELL ********************

# Cell 1: Read the Bronze Delta table
from pyspark.sql import functions as F

df_bronze = spark.table("bronze.transactions")
print("Bronze rows:", df_bronze.count())
display(df_bronze.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 2: Inspect the schema


# CELL ********************

# Cell 2: Check the current schema
df_bronze.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 3: Cast columns to proper data types


# CELL ********************

# Cell 3: Cast data types
df_typed = (df_bronze
    .withColumn("trans_ts",   F.to_timestamp("trans_date_trans_time", "yyyy-MM-dd HH:mm:ss"))
    .withColumn("amt",        F.col("amt").cast("double"))
    .withColumn("lat",        F.col("lat").cast("double"))
    .withColumn("long",       F.col("long").cast("double"))
    .withColumn("merch_lat",  F.col("merch_lat").cast("double"))
    .withColumn("merch_long", F.col("merch_long").cast("double"))
    .withColumn("city_pop",   F.col("city_pop").cast("int"))
    .withColumn("is_fraud",   F.col("is_fraud").cast("int"))
    .withColumn("dob_date",   F.to_date("dob", "yyyy-MM-dd"))
)

# Validation: no nulls should appear after casting
print("Null timestamps:", df_typed.filter(F.col("trans_ts").isNull()).count())
print("Null amounts:", df_typed.filter(F.col("amt").isNull()).count())
df_typed.select("trans_ts", "amt", "lat", "is_fraud", "dob_date").printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 4: Remove duplicate transactions


# CELL ********************

# Cell 4: Remove duplicates
df_dedup = df_typed.dropDuplicates(["trans_num"])

print("Before dedupe:", df_typed.count())
print("After dedupe: ", df_dedup.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 5: Mask the card number

# CELL ********************

# Cell 5: Hash the card number
df_card = df_dedup.withColumn("card_id", F.sha2(F.col("cc_num"), 256))

display(df_card.select("cc_num", "card_id").limit(3))
print("Distinct cards:", df_card.select("card_id").distinct().count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 6: Add time features


# CELL ********************

# Cell 6: Time features
df_time = (df_card
    .withColumn("trans_date",  F.to_date("trans_ts"))
    .withColumn("trans_hour",  F.hour("trans_ts"))
    .withColumn("day_of_week", F.date_format("trans_ts", "EEEE"))
    .withColumn("is_night",
        F.when((F.col("trans_hour") >= 22) | (F.col("trans_hour") < 4), 1).otherwise(0))
)

display(df_time.select("trans_ts", "trans_date", "trans_hour", "day_of_week", "is_night").limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 7: Customer age and amount bands


# CELL ********************

# Cell 7: Age and amount bands
df_age = (df_time
    .withColumn("age", F.floor(F.datediff("trans_date", "dob_date") / 365.25).cast("int"))
    .withColumn("age_band",
        F.when(F.col("age") < 25, "Under 25")
         .when(F.col("age") < 35, "25-34")
         .when(F.col("age") < 45, "35-44")
         .when(F.col("age") < 55, "45-54")
         .when(F.col("age") < 65, "55-64")
         .otherwise("65+"))
    .withColumn("amount_band",
        F.when(F.col("amt") < 10, "Under 10")
         .when(F.col("amt") < 50, "10-49")
         .when(F.col("amt") < 100, "50-99")
         .when(F.col("amt") < 500, "100-499")
         .otherwise("500+"))
)

display(df_age.select("dob", "trans_date", "age", "age_band", "amt", "amount_band").limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 8: Distance between customer and merchant
# Use the haversine formula (distance on a sphere, in km) between the customer's coordinates and the merchant's coordinates. Unusually long distances can signal fraud.

# CELL ********************

# Cell 8: Haversine distance in km
R = 6371.0   # earth radius in km
dlat = F.radians(F.col("merch_lat") - F.col("lat"))
dlon = F.radians(F.col("merch_long") - F.col("long"))
a = (F.sin(dlat / 2) ** 2
     + F.cos(F.radians("lat")) * F.cos(F.radians("merch_lat")) * F.sin(dlon / 2) ** 2)

df_dist = df_age.withColumn("distance_km", F.round(2 * R * F.asin(F.sqrt(a)), 2))

display(df_dist.select("lat", "long", "merch_lat", "merch_long", "distance_km").limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 9: Clean text fields


# CELL ********************

# Cell 9: Clean merchant and category names
df_clean = (df_dist
    .withColumn("merchant_name", F.regexp_replace("merchant", "^fraud_", ""))
    .withColumn("category_name", F.initcap(F.regexp_replace("category", "_", " ")))
)

display(df_clean.select("merchant", "merchant_name", "category", "category_name").limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 10: Selecting final columns
# Keeping only the columns needed for analysis. 

# CELL ********************

# Cell 10: Select final columns and drop PI
df_silver = (df_clean
    .withColumn("silver_loaded_at", F.current_timestamp())
    .select(
        "trans_num", "card_id", "trans_ts", "trans_date", "trans_hour",
        "day_of_week", "is_night",
        "merchant_name", "category_name",
        "amt", "amount_band", "is_fraud",
        "gender", "age", "age_band", "job",
        "city", "state", "zip", "city_pop", "lat", "long",
        "merch_lat", "merch_long", "distance_km",
        "source_file", "silver_loaded_at"
    )
)

print("Columns:", len(df_silver.columns))
df_silver.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 11: Write the Silver table


# CELL ********************

# Cell 11: Write the Silver Delta table
(df_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver.transactions"))

print("Silver table written")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 12: Validating the Silver table
# Read it back and check counts, fraud totals, date range and bad values.

# CELL ********************

# Cell 12: Validation
s = spark.table("silver.transactions")

s.select(
    F.count("*").alias("rows"),
    F.countDistinct("trans_num").alias("distinct_txns"),
    F.countDistinct("card_id").alias("cards"),
    F.countDistinct("merchant_name").alias("merchants"),
    F.sum("is_fraud").alias("fraud_txns"),
    F.round(F.avg("is_fraud") * 100, 3).alias("fraud_rate_pct"),
    F.min("trans_ts").alias("first_txn"),
    F.max("trans_ts").alias("last_txn"),
    F.sum(F.when(F.col("trans_ts").isNull(), 1).otherwise(0)).alias("null_ts"),
    F.sum(F.when(F.col("amt") <= 0, 1).otherwise(0)).alias("non_positive_amt"),
    F.round(F.avg("distance_km"), 1).alias("avg_distance_km"),
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
