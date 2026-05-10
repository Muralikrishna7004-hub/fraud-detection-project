# Databricks notebook source
# Import Required Libraries
# Purpose: Load necessary libraries for data transformation and fraud detection feature engineering
# - pandas: For potential data manipulation
# - pyspark.sql.types: For defining data types and schemas
# - pyspark.sql.functions: For data transformations (lit, udf, col, when)

import pandas as pd
from pyspark.sql.types import *
from pyspark.sql.functions import lit
from pyspark.sql.functions import udf
from pyspark.sql.functions import col, when

# COMMAND ----------

# Load Bronze Layer Tables
# Purpose: Read raw data from the bronze layer (ingestion layer) to begin silver layer transformations
# - df_transactions: Contains raw transaction data with amounts, balances, and fraud labels
# - df_customers: Contains customer demographic and risk profile information
# - df_merchants: Contains merchant business information and risk levels
# Why: We need all three sources to enrich transactions with customer and merchant context for fraud detection

df_transactions = spark.table("fraud.bronze.transactions")
df_customers = spark.table("fraud.bronze.customers")
df_merchants = spark.table("fraud.bronze.merchants")

# COMMAND ----------

# Create Enriched Silver Layer Dataset
# Purpose: Join transactions with customer and merchant data to create a comprehensive view for fraud analysis
# Operations:
# 1. Left join transactions with customers on customer_id to add customer demographics and risk profiles
# 2. Left join with merchants on merchant_id to add merchant category and risk information
# 3. Rename balance columns for clarity:
#    - oldbalanceOrg → sender_balance_before: Balance before transaction for sender
#    - newbalanceOrig → sender_balance_after: Balance after transaction for sender
#    - oldbalanceDest → receiver_balance_before: Balance before transaction for receiver
#    - newbalanceDest → receiver_balance_after: Balance after transaction for receiver
# Why: Clear column names improve code readability and make balance anomaly detection more intuitive

df_silver = df_transactions.alias("t") \
    .join(df_customers.alias("c"), on="customer_id", how="left") \
    .join(df_merchants.alias("m"), on="merchant_id", how="left") \
    .withColumnRenamed("oldbalanceOrg", "sender_balance_before") \
    .withColumnRenamed("newbalanceOrig", "sender_balance_after") \
    .withColumnRenamed("oldbalanceDest", "receiver_balance_before") \
    .withColumnRenamed("newbalanceDest", "receiver_balance_after")

display(df_silver)

# COMMAND ----------

# Add Balance Anomaly Detection Features
# Purpose: Create binary indicators for suspicious balance patterns that often indicate fraudulent transactions
# Features:
# 1. insufficient_balance (1/0): Flags when sender tries to send more than available balance
#    - Why: Legitimate systems shouldn't allow overdrafts; this indicates system manipulation
# 2. no_balance_change (1/0): Flags when both before and after balances are zero
#    - Why: Transactions with zero balances on both sides are suspicious/fake
# 3. balance_mismatch (1/0): Flags when calculated balance doesn't match reported balance
#    - Why: Formula should be: sender_balance_after = sender_balance_before - amount
#    - Mismatch indicates data tampering or transaction anomalies

# 1. Insufficient balance (cannot send more than available)
df_silver = df_silver.withColumn(
    "insufficient_balance",
    when(col("sender_balance_before") < col("amount"), 1).otherwise(0)
)

# 2. No balance change (suspicious / fake transaction)
df_silver = df_silver.withColumn(
    "no_balance_change",
    when(
        (col("sender_balance_before") == 0) & 
        (col("sender_balance_after") == 0),
        1
    ).otherwise(0)
)

# 3. Balance mismatch (calculation not matching)
df_silver = df_silver.withColumn(
    "balance_mismatch",
    when(
        col("sender_balance_before") - col("amount") != col("sender_balance_after"),
        1
    ).otherwise(0)
)

# COMMAND ----------

# Add Risk-Based Binary Indicators
# Purpose: Create fraud detection features based on transaction, customer, and merchant risk attributes
# Features:
# 1. is_high_amount (1/0): Flags transactions over $200,000
#    - Why: Large amounts have higher fraud risk and potential impact
# 2. is_high_risk_type (1/0): Flags TRANSFER and CASH_OUT transaction types
#    - Why: These types are commonly used in money laundering and fraud schemes
# 3. customer_high_risk (1/0): Flags customers with "High" risk profile
#    - Why: Customers with prior suspicious activity are more likely to commit fraud
# 4. merchant_high_risk (1/0): Flags merchants with "High" risk level
#    - Why: Some merchants may be compromised or involved in fraudulent activities
# 5. merchant_inactive (1/0): Flags transactions with inactive merchants
#    - Why: Inactive merchants receiving payments is highly suspicious
# 6. city_mismatch (1/0): Flags when customer and merchant are in different cities
#    - Why: While legitimate, geographic distance can indicate card-not-present fraud

df_silver = df_silver \
    .withColumn("is_high_amount", when(col("amount") > 200000, 1).otherwise(0)) \
    .withColumn("is_high_risk_type", when(col("type").isin("TRANSFER", "CASH_OUT"), 1).otherwise(0)) \
    .withColumn("customer_high_risk", when(col("risk_profile") == "High", 1).otherwise(0)) \
    .withColumn("merchant_high_risk", when(col("risk_level") == "High", 1).otherwise(0)) \
    .withColumn("merchant_inactive", when(col("merchant_status") == "Inactive", 1).otherwise(0)) \
    .withColumn("city_mismatch", when(col("customer_city") != col("merchant_city"), 1).otherwise(0))

# COMMAND ----------

# Checkpoint: Verify Risk Indicators
# Purpose: Display the dataset to visually confirm all 6 binary risk indicators were added correctly
# Why: This is a validation step before calculating the weighted fraud score

display(df_silver)

# COMMAND ----------

# Calculate Weighted Fraud Score
# Purpose: Combine multiple risk indicators into a single fraud risk score (0-100 scale)
# Scoring Logic: Each risk factor is weighted based on its fraud correlation strength
# Weights:
#   - is_high_amount (30 points): Highest weight - large amounts have greatest fraud impact
#   - is_high_risk_type (25 points): High weight - TRANSFER/CASH_OUT are primary fraud vectors
#   - customer_high_risk (15 points): Moderate weight - customer history is important
#   - merchant_high_risk (15 points): Moderate weight - merchant reputation matters
#   - merchant_inactive (10 points): Low-moderate weight - unusual but not always fraudulent
#   - city_mismatch (5 points): Lowest weight - common in legitimate online transactions
# Maximum possible score: 100 (all risk factors present)
# Why: Weighted scoring allows prioritization of alerts based on overall risk level

df_silver = df_silver.withColumn(
    "fraud_score",
    col("is_high_amount") * 30 +
    col("is_high_risk_type") * 25 +
    col("customer_high_risk") * 15 +
    col("merchant_high_risk") * 15 +
    col("merchant_inactive") * 10 +
    col("city_mismatch") * 5
)

# COMMAND ----------

# Checkpoint: Verify Fraud Score Calculation
# Purpose: Display the dataset to confirm the fraud_score column was computed correctly
# Why: Validates that the weighted sum is producing expected score ranges (0-100)

display(df_silver)

# COMMAND ----------

# Categorize Fraud Priority Levels
# Purpose: Convert numeric fraud_score into actionable priority categories for investigation teams
# Priority Thresholds:
#   - High (score >= 70): Immediate investigation required - multiple high-risk factors present
#   - Medium (score 40-69): Review within 24 hours - moderate risk factors present
#   - Low (score < 40): Routine monitoring - minimal risk indicators
# Why: Priority categories help fraud analysts triage their workload and focus on highest-risk cases first

df_silver = df_silver.withColumn(
    "fraud_priority",
    when(col("fraud_score") >= 70, "High")
    .when(col("fraud_score") >= 40, "Medium")
    .otherwise("Low")
)

# COMMAND ----------

# Checkpoint: Verify Fraud Priority Assignment
# Purpose: Display the dataset to confirm fraud_priority categories (High/Medium/Low) were assigned correctly
# Why: Ensures the threshold logic is working and transactions are properly categorized for triage

display(df_silver)

# COMMAND ----------

# Create Binary Fraud Flag for Alerting
# Purpose: Generate a simple 1/0 flag to indicate whether a transaction requires investigation
# Logic:
#   - fraud_flag = 1: Transaction has High or Medium priority (requires review)
#   - fraud_flag = 0: Transaction has Low priority (routine monitoring only)
# Why: Binary flags are easier to use in downstream systems like dashboards, alerts, and automated workflows
#      compared to categorical values

df_silver = df_silver.withColumn(
    "fraud_flag",
    when(col("fraud_priority").isin("High", "Medium"), 1).otherwise(0)
)

# COMMAND ----------

# Write Enriched Data to Silver Layer Table
# Purpose: Persist the fully transformed and enriched dataset to the silver layer for consumption
# Operations:
# 1. Create fraud.silver schema if it doesn't exist
# 2. Write DataFrame to transactions_enriched table in Delta format
# Configuration:
#   - mode("overwrite"): Replace entire table contents on each run (full refresh)
#   - option("overwriteSchema", "true"): Allow schema changes (e.g., renamed columns, new features)
# Why: Silver layer provides clean, enriched, business-ready data for:
#      - Fraud detection dashboards and alerts
#      - ML model training and scoring
#      - Analytics and reporting

spark.sql("CREATE SCHEMA IF NOT EXISTS fraud.silver")

df_silver.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("fraud.silver.transactions_enriched")

# COMMAND ----------

# Validation: Check Fraud Priority Distribution
# Purpose: Query the silver table to verify data was written successfully and review priority distribution
# Expected Output: Count of transactions by fraud_priority (High, Medium, Low)
# Why: This validation step helps ensure:
#      - Table write succeeded
#      - Priority thresholds are creating reasonable distributions
#      - Data is ready for downstream consumption

spark.sql("SELECT fraud_priority, COUNT(*) FROM fraud.silver.transactions_enriched GROUP BY fraud_priority").show()

# COMMAND ----------

# Display Final Enriched Dataset
# Purpose: Show the complete transformed dataset with all fraud detection features in the DataFrame
# Includes: Original transaction data + customer/merchant enrichment + 6 risk indicators + fraud_score + 
#           fraud_priority + fraud_flag + balance anomaly features
# Why: Final verification that all transformation steps executed correctly before downstream use

display(df_silver)

# COMMAND ----------

# Model Performance Analysis: Actual Fraud vs Predicted Fraud Flag
# Purpose: Compare the ground truth fraud labels (isFraud) against our rule-based predictions (fraud_flag)
# Output Interpretation:
#   - isFraud=1, fraud_flag=1: True Positives (correctly identified fraud)
#   - isFraud=1, fraud_flag=0: False Negatives (missed fraud - bad!)
#   - isFraud=0, fraud_flag=1: False Positives (false alarms - creates workload)
#   - isFraud=0, fraud_flag=0: True Negatives (correctly identified legitimate transactions)
# Why: This confusion matrix helps evaluate the effectiveness of our fraud scoring rules and
#      identify areas for improvement (e.g., adjust weights, add features, tune thresholds)

from pyspark.sql.functions import col

df_silver.groupBy("isFraud", "fraud_flag").count().show()

# COMMAND ----------

# Final Write: Persist Complete Dataset to Silver Table
# Purpose: Write the validated, enriched dataset to the silver layer table
# Configuration:
#   - mode("overwrite"): Full table refresh with latest transformations
#   - Delta format: ACID transactions, time travel, schema evolution support
# Note: This cell appears redundant with Cell 12, but ensures the final DataFrame state
#       (after all validations and displays) is persisted
# Why: Guarantees the table contains the exact dataset that was validated in the analysis cells

df_silver.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("fraud.silver.transactions_enriched")