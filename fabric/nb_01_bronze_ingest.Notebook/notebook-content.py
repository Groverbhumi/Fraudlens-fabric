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

# CELL ********************

for s in ["bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {s}")

spark.sql("SHOW SCHEMAS").show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("SHOW SCHEMAS").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

src = "Files/landing/transactions/*.csv"

df = (spark.read
      .option("header", True)
      .option("inferSchema", False)  
      .csv(src))

df = (df.drop("_c0")                                  
        .withColumn("source_file", F.col("_metadata.file_name"))
        .withColumn("ingested_at", F.current_timestamp()))

(df.write.format("delta")
   .mode("overwrite")
   .saveAsTable("bronze.transactions"))

print("rows written:", spark.table("bronze.transactions").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.table("bronze.transactions").groupBy("source_file").count().show(truncate=False)
spark.table("bronze.transactions").printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
