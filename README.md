# TubeInsights | YouTube Trending Data Pipeline

[Open the live dashboard](https://tubeinsights-kizd.onrender.com/) · [Run a local demo](#run-a-local-demo) · [Inspect the workflow](#workflow-execution) · [Query the data](#query-the-data)

TubeInsights compares YouTube videos that appeared in trending snapshots across **10 markets**. The AWS batch pipeline combines historical CSV files with YouTube Data API responses, validates each region, and publishes three analytics tables for a Streamlit dashboard hosted on Render.

**Try it:** Open **Channel duel**, select **India**, and compare **T-Series** with **Marvel Entertainment**. In the snapshot below, T-Series leads on recorded views, while Marvel has the higher likes-to-views ratio. Switch the ranking metric to likes to see how the leaderboard changes.

[![TubeInsights showing the India channel rankings and a side-by-side comparison of T-Series and Marvel Entertainment](docs/images/tubeinsights.png)](https://tubeinsights-kizd.onrender.com/)

> **How to read the numbers**  
> A video can appear on several trending dates. If it records 100 views on Monday and 120 on Tuesday, summing the snapshots gives 220. The increase was 20. TubeInsights reports recorded counts, so totals can include the same views more than once.

## Explore the dashboard

| View | What you can do |
| --- | --- |
| **Channel duel** | Rank channels in a market and compare two by views, likes, comments and distinct videos. |
| **Market trends** | Compare daily snapshots for several regions over a selected date range. |
| **Categories** | Rank categories within one market and inspect their share of the selected metric. |
| **Data health** | Find missing markets, count distinct dates and compare each region’s latest date with the newest available date. |
| **AI Assistant** | Ask for local rankings or use Gemini to interpret a computed summary in English or Hinglish. |
| **Pipeline** | Inspect the latest Step Functions execution, quality results and available Glue job durations. This view cannot start a run. |

The dashboard caches each report for 30 minutes. **Refresh from Athena** clears the cache and reloads the active report. **Download CSV** exports the filtered rows.

**Markets** · Canada (CA), Germany (DE), France (FR), United Kingdom (GB), India (IN), Japan (JP), South Korea (KR), Mexico (MX), Russia (RU) and United States (US).

## Architecture

The pipeline runs on demand in AWS. Opening the dashboard reads existing Gold data through Athena. It does not start ingestion or run the Glue jobs.

```mermaid
flowchart TD
    API[YouTube Data API] --> L[Ingestion Lambda]
    L --> B[(S3 Bronze)]
    H[Historical CSV files] --> B
    B --> G1[Glue PySpark job]
    G1 --> S[(Silver statistics)]
    B -->|Reference JSON event| R[Reference Lambda]
    R --> C[(Silver categories)]
    S --> Q{Athena checks via Lambda}
    C --> Q
    Q -->|Pass| G2[Glue joins and aggregates Silver data]
    Q -->|Fail| F[SNS alert and failed execution]
    G2 --> A[(S3 Gold Parquet)]
    A --> T[Athena SQL]
    T --> D[Streamlit on Render]
```

The **Glue Data Catalog** maps table names and partitions to S3 locations. **Step Functions** coordinates the main workflow. Reference conversion runs separately through an S3 notification, so its completion must be checked independently.

[Original architecture diagram](YouTube%20Trending%20Data%20Pipeline.png) · The original design includes scheduling, parallel tasks and QuickSight. The execution below shows the current workflow. Render hosts the dashboard.

## Workflow execution

![Successful AWS Step Functions execution showing ingestion, region checks, Silver processing, the quality gate, Gold aggregation and SNS notifications](docs/images/step-functions.webp)

[Open the full-size execution graph](docs/images/step-functions.webp) · [Read the state machine definition](step_functions/pipeline_orchestation.json)

Green states show the path taken in this successful run. The dark branches show how the workflow handles failures.

1. **Ingest and verify.** Lambda collects regional data. The workflow checks the ingestion response and verifies coverage of all ten expected regions before starting Glue.
2. **Build Silver.** PySpark standardizes CSV and JSON records, parses dates, filters invalid rows and deduplicates by region, video ID and trending date. The reference Lambda converts category JSON to Parquet.
3. **Evaluate quality.** A Lambda queries both Silver tables through Athena. Only a true `quality_passed` result allows the Gold job to start.
4. **Publish Gold.** Glue joins statistics to category metadata by region and category ID, computes aggregates and writes region-partitioned Parquet. SNS reports successful completion.

Incomplete ingestion, job failures, failed checks and errors executing the checks follow separate branches. A failed run ends at `PipelineFailed`. If the quality Lambda already sent an alert, the workflow can skip a duplicate notification.

## Data quality gate

[Validation code](data_quality/dq_lambda.py) runs SQL checks over the Silver tables before aggregation. These defaults are specific to this project.

| Check | Passing condition |
| --- | --- |
| Volume | At least 10,000 statistics rows across all regions by default |
| Coverage | Both statistics and reference data contain exactly the expected region set |
| Freshness | Each region’s latest trending date is today or yesterday in UTC |
| Uniqueness | No duplicate region, video ID and trending date combinations |
| Required fields and metrics | Valid keys, populated required metrics and no invalid numeric values under the configured checks |
| Completeness | At most 5% null titles and 5% null channel titles per region by default |
| Category reference | Category IDs are unique within each region |

The Lambda reads `DQ_MIN_ROW_COUNT` and `DQ_MAX_NULL_PERCENT` for the two configurable thresholds. A historical-only load can fail freshness even if the files were processed today. The dashboard’s relative date comparison can also show zero lag when every region is equally stale.

## Data model

| Layer | Table or input | What a record represents |
| --- | --- | --- |
| Bronze | Historical Kaggle CSV and YouTube API JSON | Source data retained for reprocessing |
| Silver | `clean_statistics` | One video in one region on one trending date |
| Silver | `clean_reference_data` | One category ID and its metadata in a region |
| Gold | `trending_analytics` | One region and date with daily video and engagement totals |
| Gold | `channel_analytics` | One region and channel title across all available dates |
| Gold | `category_analytics` | One region, date and category with video and engagement totals |

Channel rankings group by display title. Different channels with the same title can therefore be combined. The channel table has no daily breakdown.

### Query the data

Select the Gold database in Athena. This query ranks channels for India and keeps the most recent aggregation for each title, matching the dashboard’s report selection.

```sql
WITH ranked AS (
    SELECT channel_title, total_videos, total_views, total_likes,
           ROW_NUMBER() OVER (
               PARTITION BY region, channel_title
               ORDER BY "_aggregated_at" DESC
           ) AS rn
    FROM channel_analytics
    WHERE region = 'in'
)
SELECT channel_title, total_videos, total_views,
       ROUND(100.0 * total_likes / NULLIF(total_views, 0), 2) AS likes_pct
FROM ranked
WHERE rn = 1
ORDER BY total_views DESC
LIMIT 10;
```

To check regional coverage, compare the first and last dates with the number of distinct dates. A long date range can contain gaps.

```sql
SELECT region, MIN(trending_date_parsed) AS first_date,
       MAX(trending_date_parsed) AS latest_date,
       COUNT(DISTINCT trending_date_parsed) AS observed_days
FROM trending_analytics
GROUP BY region
ORDER BY region;
```

## Run a local demo

Use Python 3.12 and Git. Demo mode uses synthetic records and an illustrative pipeline execution. It requires no AWS credentials or Gemini key.

**Windows PowerShell**

```powershell
git clone https://github.com/ayushsingh47744/Youtube-Data-Pipeline.git
Set-Location Youtube-Data-Pipeline/dashboard
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
$env:TUBE_DEMO = "1"
python -m streamlit run app.py
```

**macOS or Linux**

```bash
git clone https://github.com/ayushsingh47744/Youtube-Data-Pipeline.git
cd Youtube-Data-Pipeline/dashboard
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
TUBE_DEMO=1 python -m streamlit run app.py
```

Open the local URL printed by Streamlit, usually [localhost:8501](http://localhost:8501). To switch PowerShell back to AWS mode, stop the server, run `$env:TUBE_DEMO = "0"` and restart after configuring AWS access.

## Connect to AWS

The repository contains application code and workflow definitions. Cloning it does not provision AWS resources. To use an existing pipeline, start at step 4.

1. **Prepare storage and metadata.** Create separate S3 locations for Bronze, Silver, Gold and Athena results. Register the Silver and Gold tables in the Glue Data Catalog, including region partitions. Keep the historical files in Bronze because the Glue jobs use overwrite mode for their outputs.
2. **Configure processing.** Deploy the ingestion, reference and quality Lambdas with their dependencies. Set the YouTube API key in the ingestion environment. Configure S3 notifications for reference files, create the two Glue jobs and set the quality Lambda’s `ATHENA_S3_OUTPUT`, `ATHENA_WORKGROUP` and `SNS_ALERT_TOPIC_ARN`.
3. **Wire the workflow.** Review the IAM policies and replace account-specific ARNs, bucket names, database names and job arguments in the scripts and state machine. Create a Standard workflow, confirm the SNS subscription and start a manual execution with `{}`. Check the execution graph and CloudWatch logs before querying Gold.
4. **Configure the dashboard.** Review the constants in [database.py](dashboard/database.py). The checked-in client uses `ap-southeast-2`, a Gold database, the `tubeinsights-dashboard` workgroup and an S3 results prefix. Change these constants for another deployment. The client submits SQL with Boto3 and runs `aws s3 cp` to download the result CSV. Ensure the AWS CLI from the requirements file is on PATH.
5. **Grant scoped access.** Use a dedicated dashboard identity with access to the Athena workgroup, Glue table metadata, Gold reads and the query-results prefix. The monitor also reads Step Functions execution history and Glue job runs. Set `STATE_MACHINE_ARN` if the default workflow name differs.

### Deploy on Render

Create a Python web service from this repository and use the following settings.

| Setting | Value |
| --- | --- |
| Branch | `main` |
| Root directory | `dashboard` |
| Build command | `pip install -r requirements.txt` |
| Start command | `python -m streamlit run app.py --server.port=$PORT --server.address=0.0.0.0 --server.headless=true --client.toolbarMode=minimal` |

Set `TUBE_DEMO=0` for AWS mode. Configure `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in the hosting service’s secret settings if using access keys. Include `AWS_SESSION_TOKEN` for temporary credentials. Keep credential files and API keys out of Git.

**Optional assistant:** Set `GEMINI_API_KEY` and optionally `GEMINI_MODEL` to enable Gemini. Local rankings work without a key. Gemini receives the question and a computed summary. The application selects from predefined SQL reports. Public use can incur Athena, S3 and Gemini charges.

## Troubleshooting

| Symptom | First check |
| --- | --- |
| Athena succeeds but the report fails to load | Check `aws --version`, result-object read access and the download logs. |
| Gold data appears unchanged | Inspect the latest execution and quality gate, then refresh the cached report. |
| Monitor shows **Review** after AWS reports success | The monitor expects an explicit `TransformReferenceData` state. The current workflow uses an independent S3 trigger. Verify its Lambda logs and Silver reference data separately. |
| A region has fewer observed days | Compare source history and missing dates before interpreting lower aggregate counts. |

## Repository guide

| Path | Responsibility |
| --- | --- |
| [lambdas/](lambdas/) | YouTube ingestion and JSON-to-Parquet conversion |
| [glue_jobs/bronze_to_silver_statistics.py](glue_jobs/bronze_to_silver_statistics.py) | Cleaning, deduplication and regional partitions |
| [data_quality/dq_lambda.py](data_quality/dq_lambda.py) | Athena validation and failure reporting |
| [glue_jobs/silver_to_gold_analytics.py](glue_jobs/silver_to_gold_analytics.py) | Category enrichment, rankings and aggregates |
| [step_functions/pipeline_orchestation.json](step_functions/pipeline_orchestation.json) | State machine, retries and failure routes |
| [iam_permission/](iam_permission/) | IAM policy definitions |
| [dashboard/](dashboard/) | Streamlit interface, data access, Plotly charts, assistant and monitor |
| [scripts/](scripts/) | Data transfer utilities |

Built by [Ayush Singh](https://github.com/ayushsingh47744) · [Live dashboard](https://tubeinsights-kizd.onrender.com/) · [Source code](https://github.com/ayushsingh47744/Youtube-Data-Pipeline)
