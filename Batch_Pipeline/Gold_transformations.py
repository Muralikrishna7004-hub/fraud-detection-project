# Databricks notebook source
# Create Gold Schema for Business Analytics
# Purpose: Establish the gold layer schema to store aggregated, business-ready analytical tables
# Gold Layer Characteristics:
#   - Highly aggregated data optimized for specific business questions
#   - Denormalized for fast query performance
#   - Designed for dashboards, reports, and executive analytics
# Why: Gold tables provide pre-computed metrics that power real-time fraud monitoring dashboards
#      and enable business users to query fraud patterns without complex SQL

spark.sql("CREATE SCHEMA IF NOT EXISTS fraud.gold")

# COMMAND ----------

# Load Silver Layer Enriched Transactions
# Purpose: Import the fully transformed and enriched dataset from silver layer as the source for gold aggregations
# Source Table: fraud.silver.transactions_enriched
#   - Contains all transactions with fraud detection features (fraud_score, fraud_priority, fraud_flag)
#   - Includes customer and merchant enrichment
#   - Has balance anomaly indicators and risk-based features
# Why: Gold tables are aggregations of silver layer data, so we load the enriched dataset once
#      and create multiple business-focused views from it

from pyspark.sql.functions import col

df_silver = spark.table("fraud.silver.transactions_enriched")

# COMMAND ----------

# Create Fraud Alerts Table - Actionable Cases Only
# Purpose: Filter and persist only High and Medium priority fraud cases that require investigation
# Business Use Cases:
#   - Real-time fraud alert dashboard showing transactions needing review
#   - Automated email/SMS notifications to fraud analysts
#   - Case management system queue for investigation workflow
# Filter Logic: fraud_priority IN ('High', 'Medium')
#   - High priority: fraud_score >= 70 (immediate action required)
#   - Medium priority: fraud_score 40-69 (review within 24 hours)
#   - Excludes Low priority (score < 40) to reduce noise and focus analyst time
# Why: Fraud teams need a focused view of actionable cases without being overwhelmed by
#      low-risk transactions that only need routine monitoring

df_alerts = df_silver.filter(
    col("fraud_priority").isin("High", "Medium")
)

df_alerts.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("fraud.gold.fraud_alerts")

# COMMAND ----------

display(df_alerts)

# COMMAND ----------

# Create Priority Summary Table - High-Level Fraud Metrics
# Purpose: Aggregate transaction counts by fraud priority level for executive reporting
# Output Schema: fraud_priority (High/Medium/Low), count (number of transactions)
# Business Use Cases:
#   - Executive dashboard showing fraud alert volumes by severity
#   - Trend analysis: tracking how High/Medium/Low priority cases change over time
#   - Resource planning: understanding investigation workload distribution
#   - KPI monitoring: measuring percentage of transactions flagged as high-risk
# Why: Leadership needs simple, high-level metrics to assess fraud risk exposure and
#      ensure fraud teams have adequate resources for the current alert volume

df_summary = df_silver.groupBy("fraud_priority").count()

df_summary.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("fraud.gold.priority_summary")

# COMMAND ----------

# Duplicate: Priority Summary Table (Same as Cell 5)
# Purpose: This cell duplicates the logic from Cell 5
# Note: This appears to be a duplicate entry. Consider removing this cell to avoid redundant processing
#       and maintain cleaner pipeline code. The priority_summary table is already created in Cell 5.

df_summary = df_silver.groupBy("fraud_priority").count()

df_summary.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("fraud.gold.priority_summary")

# COMMAND ----------

# Create High-Risk Customers Table - Repeat Offender Tracking
# Purpose: Identify customers with multiple High priority fraud cases for enhanced monitoring
# Aggregation Logic:
#   1. Filter for only High priority transactions (fraud_score >= 70)
#   2. Group by customer_id
#   3. Count the number of High priority cases per customer
# Output Schema: customer_id, fraud_count (number of High priority transactions)
# Business Use Cases:
#   - Watchlist creation: flag customers with repeated high-risk behavior
#   - Account review: prioritize full account investigations for repeat offenders
#   - Transaction limits: automatically restrict account activity for high-risk customers
#   - Pattern analysis: understand if fraud is concentrated in specific customer segments
# Why: Customers with multiple High priority cases pose elevated risk and may require
#      account suspension, enhanced verification, or law enforcement referral

df_high_risk_customers = df_silver \
    .filter(col("fraud_priority") == "High") \
    .groupBy("customer_id") \
    .count() \
    .withColumnRenamed("count", "fraud_count")

df_high_risk_customers.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("fraud.gold.high_risk_customers")

# COMMAND ----------

# Create High-Risk Merchants Table - Merchant Fraud Detection
# Purpose: Identify merchants associated with multiple High priority fraud cases
# Aggregation Logic:
#   1. Filter for only High priority transactions (fraud_score >= 70)
#   2. Group by merchant_id
#   3. Count the number of High priority cases per merchant
# Output Schema: merchant_id, fraud_count (number of High priority transactions)
# Business Use Cases:
#   - Merchant blocklist: suspend or review merchants with repeated fraud patterns
#   - Payment processor alerts: notify payment networks of compromised merchants
#   - Contract review: evaluate whether to terminate merchant relationships
#   - Geographic analysis: identify regions with higher merchant fraud rates
#   - Category analysis: understand which merchant types (e.g., Travel, Electronics) have higher fraud
# Why: High fraud counts may indicate compromised merchant systems (data breaches),
#      fraudulent merchant operations, or merchants targeted by organized fraud rings

df_high_risk_merchants = df_silver \
    .filter(col("fraud_priority") == "High") \
    .groupBy("merchant_id") \
    .count() \
    .withColumnRenamed("count", "fraud_count")

df_high_risk_merchants.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("fraud.gold.high_risk_merchants")

# COMMAND ----------

# Create Fraud by Transaction Type Table - Fraud Pattern Analysis
# Purpose: Analyze fraud distribution across different transaction types and priority levels
# Aggregation Logic:
#   - Group by transaction type (PAYMENT, TRANSFER, CASH_OUT, CASH_IN, DEBIT)
#   - And fraud_priority (High, Medium, Low)
#   - Count transactions in each combination
# Output Schema: type, fraud_priority, count
# Business Use Cases:
#   - Risk modeling: understand which transaction types have highest fraud rates
#   - Control tuning: adjust fraud detection rules based on type-specific patterns
#   - Fraud prevention: implement stricter controls on high-risk transaction types
#   - Example insights:
#     * "CASH_OUT has 3x more High priority fraud than PAYMENT"
#     * "TRANSFER transactions need additional verification steps"
# Why: Different transaction types have different fraud risk profiles. CASH_OUT and TRANSFER
#      are typically higher risk than PAYMENT. This analysis helps optimize fraud controls
#      and allocate investigation resources to the riskiest transaction types

df_type_summary = df_silver \
    .groupBy("type", "fraud_priority") \
    .count()

df_type_summary.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("fraud.gold.fraud_by_type")

# COMMAND ----------

# Create Fraud by City Table - Geographic Fraud Hotspot Analysis
# Purpose: Analyze fraud patterns by customer location to identify high-risk geographic areas
# Aggregation Logic:
#   - Group by customer_city (customer's registered location)
#   - And fraud_priority (High, Medium, Low)
#   - Count transactions in each combination
# Output Schema: customer_city, fraud_priority, count
# Business Use Cases:
#   - Geographic risk scoring: identify cities with disproportionately high fraud rates
#   - Regional fraud prevention: deploy targeted controls in high-risk regions
#   - Resource allocation: assign more fraud analysts to offices serving high-risk areas
#   - Marketing decisions: adjust customer acquisition strategies in fraud hotspots
#   - Regulatory compliance: provide geographic fraud reporting to regulators
#   - Example insights:
#     * "New York has 5x more High priority fraud cases than Chicago"
#     * "Dallas customers show 40% Medium priority rate vs 15% company average"
# Why: Fraud risk varies significantly by geography due to local crime patterns,
#      economic conditions, and organized fraud operations targeting specific regions

df_city_summary = df_silver \
    .groupBy("customer_city", "fraud_priority") \
    .count()

df_city_summary.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("fraud.gold.fraud_by_city")

# COMMAND ----------

# Validation: List All Gold Layer Tables
# Purpose: Verify that all gold layer tables were created successfully
# Expected Output: List of tables in fraud.gold schema
#   1. fraud_alerts - High/Medium priority transactions requiring investigation
#   2. priority_summary - Transaction counts by fraud priority level
#   3. high_risk_customers - Customers with multiple High priority fraud cases
#   4. high_risk_merchants - Merchants associated with multiple High priority fraud cases
#   5. fraud_by_type - Fraud distribution across transaction types
#   6. fraud_by_city - Geographic fraud patterns by customer city
# Why: Final validation ensures the gold layer pipeline completed successfully and
#      all analytical tables are ready for consumption by BI tools, dashboards, and reports

spark.sql("SHOW TABLES IN fraud.gold").show()