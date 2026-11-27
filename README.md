# YouTube Trending Data Pipeline

A cloud-native ETL pipeline that collects YouTube trending video data, processes it through a **Medallion Architecture (Bronze → Silver → Gold)**, validates data quality, and generates analytics-ready datasets using AWS services.

The pipeline integrates AWS Lambda, Amazon S3, AWS Glue, Amazon Athena, AWS Step Functions, Amazon SNS, and Amazon CloudWatch to automate data ingestion, transformation, validation, orchestration, and monitoring.

![YouTube Trending Data Pipeline](YouTube%20Trending%20Data%20Pipeline.png)

---

## Overview

This project is designed to build an automated data pipeline for analyzing YouTube trending videos across multiple regions.

It processes historical Kaggle data and is being extended with live data ingestion through the YouTube Data API v3.

The pipeline follows a three-layer architecture:

- **Bronze:** Stores raw source data.
- **Silver:** Stores cleaned, standardized and transformed data in Parquet format.
- **Gold:** Stores aggregated datasets for analytical queries and reporting.

Data processing is orchestrated through AWS Step Functions, with data quality checks acting as a gate before Gold-layer processing.

---

## Architecture

```mermaid
flowchart LR
    A[Kaggle Dataset] --> B[Amazon S3 Bronze]
    Y[YouTube Data API] --> L[AWS Lambda Ingestion]
    L --> B

    B --> C[AWS Glue / Lambda]
    C --> D[Amazon S3 Silver]

    D --> E[Data Quality Lambda]
    E -->|Passed| F[AWS Glue Gold ETL]
    E -->|Failed| N[Amazon SNS Alert]

    F --> G[Amazon S3 Gold]
    G --> H[AWS Glue Data Catalog]
    H --> I[Amazon Athena]
    I --> J[Analytics]

    K[AWS Step Functions] -. Orchestration .-> L
    K -. Orchestration .-> C
    K -. Orchestration .-> E
    K -. Orchestration .-> F

    M[Amazon CloudWatch] -. Monitoring .-> K
```

---

## Tech Stack

| Category | Technology |
|---|---|
| Cloud Platform | AWS |
| Data Storage | Amazon S3 |
| Data Processing | AWS Lambda, AWS Glue |
| ETL | PySpark |
| Orchestration | AWS Step Functions |
| Scheduling | Amazon EventBridge |
| Data Catalog | AWS Glue Data Catalog |
| Query Engine | Amazon Athena |
| Notifications | Amazon SNS |
| Monitoring | Amazon CloudWatch |
| Security | AWS IAM |
| Programming Languages | Python, SQL |
| Data Format | Parquet |

---

## Project Structure

```text
yt-data-pipeline/
│
├── data/
│   └── Historical Kaggle Dataset
│
├── data_quality/
│   └── dq_lambda.py
│
├── glue_jobs/
│   ├── bronze_to_silver_statistics.py
│   └── silver_to_gold_analytics.py
│
├── iam_permission/
│   ├── yt-data-pipeline-glue-access.json
│   ├── yt-data-pipeline-lambda-access.json
│   └── yt-data-pipeline-sfn-access.json
│
├── lambdas/
│   ├── youtube_api_ingestion/
│   └── json_to_parquet/
│
├── scripts/
│   └── aws_copy.sh
│
├── step_functions/
│   └── pipeline_orchestration.json
│
├── README.md
└── YouTube Trending Data Pipeline.png
```

---

## Data Flow

### 1. Data Collection – Bronze Layer

The pipeline uses two sources of data:

- **Kaggle:** Historical YouTube trending datasets containing video statistics and category information.
- **YouTube Data API v3:** Planned live ingestion of trending video data from configured regions.

Raw data is stored in Amazon S3 Bronze without extensive transformation.

<details>
<summary>Bronze bucket</summary>

```text
yt-data-pipeline-brozne47744
```

</details>

The Bronze layer serves as the initial storage layer for raw source data.

---

### 2. Silver Layer – Data Transformation

The Silver layer transforms raw data into structured, clean and analytics-ready datasets.

#### JSON Transformation – AWS Lambda

The Lambda function processes category reference JSON files and converts them into Parquet format.

#### CSV Transformation – AWS Glue

AWS Glue with PySpark is used to process historical CSV datasets.

Planned transformations include:

- Schema standardization.
- Handling null values.
- Removing duplicate records.
- Data type conversion.
- Standardizing regional information.
- Converting CSV data into Parquet.

<details>
<summary>Silver bucket</summary>

```text
yt-data-pipeline-silver47744
```

</details>

The Silver layer stores processed data in Parquet format for efficient downstream querying and analytics.

---

### 3. Data Quality Gate

Before Gold-layer processing, the Data Quality Lambda validates the Silver datasets.

The validation process includes:

| Check | Description |
|---|---|
| Row Count | Verifies that the dataset contains the minimum required records. |
| Null Validation | Checks null percentages in critical columns. |
| Schema Validation | Verifies the presence of required columns. |
| Value Range | Checks for unreasonable numeric values, such as negative views. |
| Data Freshness | Checks whether data contains sufficiently recent timestamps. |

#### Validation thresholds

| Check | Threshold |
|---|---|
| Minimum Row Count | 10 |
| Maximum Null Percentage | 5% |
| Maximum View Count | 50 Billion |
| Data Freshness | 48 Hours |

If validation fails, the pipeline can stop Gold-layer processing and send an alert through Amazon SNS.

---

### 4. Gold Layer – Business Analytics

The Gold layer transforms Silver data into aggregated datasets designed for analytical queries.

The AWS Glue ETL job generates three business-oriented datasets.

#### Trending Analytics

Provides regional and daily trending statistics.

| Column | Description |
|---|---|
| region | Region or country code |
| trending_date_parsed | Trending snapshot date |
| total_videos | Total trending videos |
| total_views | Total views |
| total_likes | Total likes |
| avg_views_per_video | Average views per video |
| avg_like_ratio | Average like ratio |
| avg_engagement_rate | Average engagement rate |
| unique_channels | Unique channels |
| unique_categories | Unique categories |

#### Channel Analytics

Analyzes channel performance across regions.

| Column | Description |
|---|---|
| channel_title | YouTube channel name |
| region | Region or country code |
| total_videos | Number of trending videos |
| total_views | Total views |
| avg_engagement_rate | Average engagement rate |
| times_trending | Number of trending appearances |
| rank_in_region | Regional ranking |
| categories | Associated categories |

#### Category Analytics

Provides category-level performance statistics.

| Column | Description |
|---|---|
| category | Video category |
| region | Region or country code |
| trending_date_parsed | Trending date |
| video_count | Number of videos |
| total_views | Total views |
| avg_engagement_rate | Average engagement rate |
| view_share_pct | Percentage of total views |

Gold datasets are intended to be stored in Parquet format and registered in the AWS Glue Data Catalog for querying through Amazon Athena.

---

## Pipeline Orchestration

AWS Step Functions coordinates the pipeline execution.

### Workflow

1. **Ingestion:** Collect data and store it in the Bronze S3 layer.
2. **Wait:** Allow time for S3 data consistency and downstream processing.
3. **Parallel Processing:** Execute Silver-layer transformation branches.
4. **Data Quality:** Validate Silver datasets.
5. **Gold Aggregation:** Execute business-level aggregations if validation passes.
6. **Notification:** Send pipeline success or failure notifications through Amazon SNS.

The workflow supports error handling and failure paths for pipeline execution.

---

## AWS Services

| AWS Service | Purpose |
|---|---|
| Amazon S3 | Stores Bronze, Silver and Gold datasets. |
| AWS Lambda | Data ingestion, transformation and validation. |
| AWS Glue | ETL processing using PySpark. |
| AWS Glue Data Catalog | Metadata and table registration. |
| Amazon Athena | SQL-based analytics on S3 data. |
| AWS Step Functions | Workflow orchestration. |
| Amazon SNS | Pipeline alerts and notifications. |
| Amazon CloudWatch | Logging and monitoring. |
| AWS IAM | Roles and permissions management. |
| Amazon EventBridge | Scheduled pipeline execution. |

---

## Supported Regions

The historical dataset supports the following regions:

| Region Code | Country |
|---|---|
| US | United States |
| GB | United Kingdom |
| CA | Canada |
| DE | Germany |
| FR | France |
| IN | India |
| JP | Japan |
| KR | South Korea |
| MX | Mexico |
| RU | Russia |

---

## Data Sources

### Historical Dataset

The project initially uses the YouTube Trending Videos dataset from Kaggle for historical data processing and testing.

### YouTube Data API v3

The pipeline is being extended to collect live trending video information and category reference data using the YouTube Data API v3.

---

## Project Progress

| Component | Status |
|---|---|
| Historical Kaggle data collection | Completed |
| Bronze S3 bucket setup | Completed |
| Silver S3 bucket setup | Completed |
| IAM permissions configuration | In progress |
| JSON-to-Parquet Lambda | In progress |
| AWS Glue CSV transformation | In progress |
| Data Quality Lambda | Implemented |
| Step Functions orchestration | Implemented and tested |
| Gold-layer aggregation | In progress |
| Athena analytics | Planned |
| EventBridge scheduling | Planned |
| Live YouTube API ingestion | In progress |

<sub>Status reflects the current development stage and may change as additional AWS components are implemented and tested.</sub>

---

## Monitoring and Alerting

The pipeline uses AWS services for monitoring and failure notification.

- **AWS Step Functions:** Visualizes execution status and workflow failures.
- **Amazon CloudWatch:** Logs Lambda and Glue job execution details.
- **Amazon SNS:** Sends alerts when pipeline steps or data quality checks fail.
- **Amazon Athena:** Validates and analyzes processed datasets.

---

## Future Improvements

- Automate ingestion through scheduled YouTube API calls.
- Complete the end-to-end Bronze-to-Gold workflow.
- Implement automated data quality gates.
- Schedule pipeline executions using Amazon EventBridge.
- Create analytics dashboards using Amazon QuickSight.
- Improve monitoring and cost optimization.

---

## Author

**Ayush Singh**

GitHub: [ayushsingh47744](https://github.com/ayushsingh47744)

</details>
