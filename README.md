# YouTube Trending Data Pipeline

A cloud-native ETL pipeline that collects YouTube trending video data across multiple regions, processes it through a **Bronze → Silver → Gold** data architecture, validates data quality, and generates analytics-ready datasets using AWS services.

The pipeline automates data ingestion, transformation, validation, aggregation, and orchestration using AWS Lambda, Amazon S3, AWS Glue, Amazon Athena, and AWS Step Functions.

---

## Architecture

![YouTube Trending Data Pipeline Architecture](YouTube%20Trending%20Data%20Pipeline.png)

---

## Overview

This project builds an automated data pipeline for collecting, processing, cleaning, validating, and analyzing YouTube trending video data across multiple regions.

The pipeline follows the **Medallion Architecture**:

- **Bronze Layer:** Stores raw data collected from YouTube API and dataset sources.
- **Silver Layer:** Contains cleaned, transformed, and standardized data in Parquet format.
- **Data Quality Gate:** Validates processed data before allowing the pipeline to continue.
- **Gold Layer:** Stores aggregated datasets designed for analytical queries.

AWS Step Functions orchestrates the pipeline, while Amazon SNS and CloudWatch provide notifications and monitoring.

---

## Data Pipeline Flow

1. Data is collected from the YouTube Data API and dataset sources.
2. Raw data is stored in the Bronze layer of Amazon S3.
3. AWS Lambda and AWS Glue process and transform the raw data.
4. Cleaned data is converted into Parquet format and stored in the Silver layer.
5. AWS Glue Data Catalog and Crawlers register processed datasets.
6. Lambda performs data quality validation.
7. AWS Glue performs business-level aggregations.
8. Aggregated datasets are stored in the Gold layer.
9. Amazon Athena is used to query analytical datasets.

AWS Step Functions manages the execution flow, retries, parallel processing, and failure handling.

---

## Data Architecture

### 1. Bronze Layer — Raw Data

The Bronze layer stores the original data collected from different sources.

**Storage:** Amazon S3

**Data Sources:**
- YouTube Data API
- Kaggle YouTube Trending Dataset

**Responsibilities:**
- Store raw CSV and JSON data.
- Organize data by region.
- Preserve source data for downstream processing.
- Support reprocessing when required.

---

### 2. Silver Layer — Cleansed Data

The Silver layer contains cleaned and transformed datasets.

**Services:**
- AWS Lambda
- AWS Glue
- Amazon S3
- AWS Glue Data Catalog

**Transformations:**
- Handle missing and null values.
- Remove duplicate records.
- Standardize data types.
- Convert datasets into Parquet format.
- Prepare data for analytics.

---

### 3. Data Quality Gate

A dedicated Lambda function validates Silver layer datasets before the Gold layer processing begins.

**Validation Checks:**
- Row count validation.
- Null percentage validation.
- Schema validation.
- Numeric value range validation.
- Data freshness validation.

If validation fails, the pipeline can trigger failure notifications through Amazon SNS and prevent downstream processing.

---

### 4. Gold Layer — Business Aggregations

The Gold layer contains aggregated datasets prepared for analytics and reporting.

**Processing:** AWS Glue

**Storage:** Amazon S3

Planned analytical datasets:

- `trending_analytics` — trending video metrics and regional statistics.
- `channel_analytics` — channel-level performance and rankings.
- `category_analytics` — category-level metrics and view-share analysis.

Aggregated data is stored in Parquet format and registered in the AWS Glue Data Catalog.

---

## Orchestration

AWS Step Functions orchestrates the complete pipeline workflow.

The workflow includes:

- Data ingestion.
- Execution wait and synchronization.
- Parallel Silver layer processing.
- Data quality validation.
- Gold layer aggregation.
- Success and failure notifications.

The workflow uses error handling, retries, branching, and execution monitoring to manage pipeline operations.

---

## AWS Services & Technologies

| Service | Purpose |
|---|---|
| Amazon S3 | Data storage across Bronze, Silver, and Gold layers |
| AWS Lambda | Data ingestion, transformation, and validation |
| AWS Glue | ETL processing and aggregation |
| AWS Glue Data Catalog | Dataset metadata and schema management |
| AWS Glue Crawlers | Schema discovery and table registration |
| Amazon Athena | SQL analytics on S3 datasets |
| AWS Step Functions | Pipeline orchestration |
| Amazon SNS | Success and failure notifications |
| Amazon CloudWatch | Logs and monitoring |
| AWS IAM | Access control and permissions |
| Python | Data processing and automation |
| PySpark | Distributed ETL processing |
| Parquet | Optimized analytical storage |

---

## Project Structure

```text
yt-data-pipeline/
│
├── data/
│
├── data_quality/
│   └── dq_lambda.py
│
├── glue_jobs/
│
├── iam_permission/
│
├── lambdas/
│
├── scripts/
│   └── aws_copy.sh
│
├── step_functions/
│
├── README.md
│
└── YouTube Trending Data Pipeline.png
```

---

## Data Storage Format

| Layer | Format | Purpose |
|---|---|---|
| Bronze | CSV / JSON | Raw source data |
| Silver | Parquet | Cleaned and standardized data |
| Gold | Parquet | Aggregated analytics data |

---

## Analytics

Amazon Athena can be used to execute SQL queries against the datasets stored in Amazon S3.

The Gold layer is designed to support analysis such as:

- Regional trending video statistics.
- Channel performance comparisons.
- Category-level trends.
- Video view distribution.
- Trending content analysis across countries.

Amazon QuickSight can be integrated for dashboarding and visualization.

---

## Monitoring & Alerts

- **Amazon CloudWatch:** Lambda logs, execution monitoring, and debugging.
- **Amazon SNS:** Pipeline success and failure notifications.
- **AWS Step Functions:** Workflow execution tracking and failure handling.

---

## Project Status

<escape>-</escape> [x] S3 Bronze, Silver, and Gold storage architecture

<escape>-</escape> [x] Data ingestion and transformation components

<escape>-</escape> [x] AWS Lambda-based processing

<escape>-</escape> [x] AWS Glue ETL integration

<escape>-</escape> [x] Step Functions orchestration

<escape>-</escape> [x] Data quality validation workflow

<escape>-</escape> [ ] Complete Gold layer analytics

<escape>-</escape> [ ] Athena analytical query development

<escape>-</escape> [ ] QuickSight dashboard integration

---

## Future Enhancements

- Automated API ingestion scheduling.
- Advanced data quality monitoring.
- More analytical aggregation tables.
- Amazon QuickSight dashboards.
- Cost optimization and performance tuning.
- Improved pipeline observability.

---

## Author

**Ayush Singh**

GitHub: [ayushsingh47744](https://github.com/ayushsingh47744)
