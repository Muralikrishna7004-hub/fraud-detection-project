# Databricks notebook source
import pyspark.sql.functions as F

# COMMAND ----------

import pandas as pd

# Read CSV files with pandas and convert to Spark DataFrames
df_customers = spark.createDataFrame(pd.read_csv("/Workspace/Users/muralikrishnajatla525@gmail.com/customers.csv"))
df_merchants = spark.createDataFrame(pd.read_csv("/Workspace/Users/muralikrishnajatla525@gmail.com/merchants.csv"))

# COMMAND ----------

# DBTITLE 1,Load transactions
# Load transactions data
df_transactions = spark.createDataFrame(pd.read_csv("/Workspace/Users/muralikrishnajatla525@gmail.com/transactions.csv"))

# COMMAND ----------

display(df_customers)
display(df_merchants)

# COMMAND ----------

# Enrich customers
df_customers_enriched = df_customers \
    .withColumn("customer_age", F.floor(F.rand()*43 + 18)) \
    .withColumn(
        "customer_city",
        F.when(F.rand() < 0.2, "New York")
        .when(F.rand() < 0.4, "Charlotte")
        .when(F.rand() < 0.6, "Dallas")
        .when(F.rand() < 0.8, "Chicago")
        .otherwise("Atlanta")
    ) \
    .withColumn(
        "customer_segment",
        F.when(F.rand() < 0.33, "Retail")
        .when(F.rand() < 0.66, "Salary")
        .otherwise("Premium")
    ) \
    .withColumn(
        "risk_profile",
        F.when(F.rand() < 0.15, "High")
        .when(F.rand() < 0.45, "Medium")
        .otherwise("Low")
    ) \
    .withColumn("signup_year", F.floor(F.rand()*8 + 2018))

display(df_customers_enriched)

# COMMAND ----------

# Enrich merchants
df_merchants_enriched = df_merchants \
    .withColumn(
        "merchant_category",
        F.when(F.rand() < 0.2, "Retail")
        .when(F.rand() < 0.4, "Grocery")
        .when(F.rand() < 0.6, "Electronics")
        .when(F.rand() < 0.8, "Travel")
        .otherwise("Food")
    ) \
    .withColumn(
        "merchant_city",
        F.when(F.rand() < 0.2, "New York")
        .when(F.rand() < 0.4, "Charlotte")
        .when(F.rand() < 0.6, "Dallas")
        .when(F.rand() < 0.8, "Chicago")
        .otherwise("Atlanta")
    ) \
    .withColumn(
        "risk_level",
        F.when(F.rand() < 0.15, "High")
        .when(F.rand() < 0.45, "Medium")
        .otherwise("Low")
    ) \
    .withColumn(
        "merchant_status",
        F.when(F.rand() < 0.9, "Active").otherwise("Inactive")
    ) \
    .withColumn("onboard_year", F.floor(F.rand()*8 + 2018))

display(df_merchants_enriched)

# COMMAND ----------

print (df_customers_enriched.columns)
print (df_merchants_enriched.columns)

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS fraud.bronze")

df_customers_enriched.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("fraud.bronze.customers")

# COMMAND ----------

df_merchants_enriched.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("fraud.bronze.merchants")

# COMMAND ----------

# DBTITLE 1,Rename transaction columns
# Rename transaction columns for consistency
df_transactions = df_transactions \
    .withColumnRenamed("nameOrig", "customer_id") \
    .withColumnRenamed("nameDest", "merchant_id")

# COMMAND ----------

df_transactions.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("fraud.bronze.transactions")

# COMMAND ----------

# DBTITLE 1,List bronze tables
# Show all tables in bronze layer
spark.sql("SHOW TABLES IN fraud.bronze").show()