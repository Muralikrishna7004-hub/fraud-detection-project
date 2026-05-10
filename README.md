# Fraud Detection Data Engineering Pipeline

An end-to-end fraud detection data engineering project built using PySpark and Databricks, implementing Medallion Architecture (Bronze, Silver, Gold) for transaction ingestion, fraud scoring, risk analysis, and analytical reporting.

The project processes financial transaction data, enriches customer and merchant information, applies rule-based fraud detection logic, and generates business-ready fraud analytics tables for monitoring high-risk transactions and fraud trends.

The project also includes a streaming architecture prototype using Python producers, PySpark Structured Streaming, and AWS Kinesis concepts for real-time fraud detection design.

Built as a hands-on Data Engineering project focused on ETL pipelines, dimensional modeling, fraud analytics, and streaming architecture concepts.

---

# Architecture

![Architecture Diagram](Architecture/Architecture.png)


---

# Pipeline

| Layer | Purpose |
|---|---|
| Bronze Layer | Raw ingestion of transaction, customer, and merchant datasets |
| Silver Layer | Data cleaning, enrichment, fraud feature engineering, and risk scoring |
| Gold Layer | Business-ready fraud analytics and reporting tables |
| Streaming Prototype | Simulated real-time ingestion and fraud detection architecture |

---

# Key Features

## Bronze Layer
- Raw CSV ingestion using PySpark
- Customer and merchant enrichment
- Delta table creation
- Schema management and storage

## Silver Layer
- Transaction enrichment using joins
- Fraud feature engineering
- Fraud score calculation
- Fraud priority classification
- Fraud flag generation
- Balance anomaly validation

## Gold Layer
- Fraud alerts generation
- High-risk customer analysis
- High-risk merchant analysis
- Fraud trend reporting
- City-level fraud aggregation
- Transaction-type fraud analysis

## Streaming Architecture Prototype
- Simulated real-time transaction generation
- Streaming ingestion design
- Structured Streaming concepts
- AWS Kinesis streaming architecture concepts

---

# Fraud Detection Logic

The fraud detection pipeline uses rule-based scoring and risk indicators to classify transactions into High, Medium, and Low priority categories.

Risk indicators include:
- High transaction amount
- High-risk transaction types
- Customer risk profile
- Merchant risk level
- Inactive merchant activity
- Geographic mismatch
- Balance inconsistencies

Fraud scores are calculated using weighted risk indicators and converted into actionable fraud priority levels for investigation and reporting.

---

# Gold Layer Analytical Tables

The Gold layer generates business-ready analytical tables for fraud monitoring and reporting.

| Table | Purpose |
|---|---|
| fraud_alerts | High and Medium priority fraud transactions |
| priority_summary | Fraud distribution by priority |
| high_risk_customers | Customers with repeated high-risk activity |
| high_risk_merchants | Merchants associated with high-risk fraud |
| fraud_by_type | Fraud trends by transaction type |
| fraud_by_city | Geographic fraud trend analysis |

---

# Technologies Used

| Category | Technologies |
|---|---|
| Processing | PySpark, Pandas |
| Platform | Databricks |
| Streaming | Structured Streaming, AWS Kinesis Concepts |
| Programming | Python |
| Architecture | Medallion Architecture |
| Version Control | Git, GitHub |

---

# Data Modeling

The original Kaggle transaction dataset was transformed into a dimensional model for scalable analytics and reporting.

## Fact Table
- transactions.csv

## Dimension Tables
- customers.csv
- merchants.csv

---

# Project Structure

```text
fraud-detection-project/
│
├── Batch_Pipeline/
│   ├── bronze_transformations.py
│   ├── silver_transformations.py
│   └── Gold_transformations.py
│
├── Streaming/
│   ├── producer.py
│   └── streaming.py
│
├── Data/
│   ├── transactions.csv
│   ├── customers.csv
│   └── merchants.csv
│
├── Screenshots/
│
├── Architecture/
│   └── fraud_architecture_updated.png
│
├── README.md
├── requirements.txt
└── .gitignore
```

---

# Project Screenshots

## Bronze Layer Tables

![Bronze Tables](Screenshots/bronze_tables.png)

---

## Silver Layer Fraud Distribution

![Silver Layer](Screenshots/silver_priority_distribution.png)

---

## Gold Layer Tables

![Gold Tables](Screenshots/gold_tables.png)

---

## Fraud Alerts

![Fraud Alerts](Screenshots/fraud_alerts.png)

---

## Priority Summary Analytics

![Priority Summary](Screenshots/priority_summary.png)

---

# Future Enhancements

- Full AWS Kinesis integration
- Real-time fraud monitoring dashboard
- Machine learning fraud prediction models
- Kafka-based streaming ingestion
- Airflow orchestration for pipeline automation

---

# Requirements

pyspark pandas boto3

Install with:

```bash
pip install pyspark pandas boto3
```

---

# Author

Murali Krishna Jatla