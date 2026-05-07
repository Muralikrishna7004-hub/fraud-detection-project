# Real-Time Fraud Detection Data Engineering Project

## Project Overview
This project demonstrates an end-to-end fraud detection data engineering pipeline using batch and streaming architecture concepts. The pipeline processes financial transaction data, applies fraud detection rules, performs data quality checks, and generates business-ready analytical tables using Medallion Architecture (Bronze, Silver, Gold).

The project was built using PySpark, Databricks, Python, and AWS streaming concepts.

---

# Architecture

## Batch Pipeline
- Bronze Layer → Raw data ingestion
- Silver Layer → Data cleaning, transformation, validation, fraud prioritization
- Gold Layer → Business-ready analytical tables and fraud reporting

## Streaming Architecture
- Simulated real-time transaction generation using Python producer
- Streaming ingestion design using PySpark Structured Streaming
- Real-time fraud classification architecture

---

# Technologies Used

- Python
- PySpark
- Databricks
- Delta Lake
- AWS Kinesis (Streaming Architecture)
- Pandas
- SQL

---

# Data Modeling

The original Kaggle transaction dataset was transformed into a dimensional model:

## Fact Table
- transactions.csv

## Dimension Tables
- customers.csv
- merchants.csv

This design improves analytical performance and supports scalable reporting.

---

# Fraud Detection Logic

Fraud priority is classified based on transaction amount:

- High Risk → amount > 200000
- Medium Risk → amount > 50000
- Low Risk → remaining transactions

Additional validation checks:
- Sender balance validation
- Missing balance detection
- Invalid transaction identification

---

# Project Structure

```text
fraud-detection-project/
│
├── batch_pipeline/
├── streaming/
├── data/
├── screenshots/
├── architecture/
├── README.md
├── requirements.txt
└── .gitignore