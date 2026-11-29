Bronze Bucket Name - yt-data-pipeline-brozne47744
Silver Bucket Name - yt-data-pipeline-silver47744
Gold Bucket Name -  yt-data-pipeline-gold47744

Script Bucket - yt-data-pipeline-script-ap-south-1-dev

SNS ARN - arn:aws:sns:ap-southeast-2:154458646344:yt-data-pipeline-alerts-dev

Glue Bronze - yt-data-pipeline-brozne47744
Glue Silver -yt-data-pipeline-silver47744
Glue Gold - yt-data-pipeline-gold47744


--bronze_database yt-data-pipeline-brozne47744
--bronze_table raw_statistics
--silver_bucket yt-data-pipeline-silver47744
--silver_database yt-data-pipeline-silver47744
--silver_table clean_statistics

--silver_database yt-data-pipeline-silver47744
--gold_bucket yt-data-pipeline-gold47744
--gold_database yt-data-pipeline-gold47744




Steps Completed / Covered So Far
1. Data Collection: Downloaded the YouTube Trending Dataset from Kaggle, containing CSV and JSON files for 10 countries.

2. Bronze Layer – Amazon S3: Created the S3 bucket yt-data-pipeline-brozne47744 to store raw data. Organized files into country-wise folders using region codes (CA, IN, US, etc.).

3. Data Processing – AWS Lambda: Prepared a Python Lambda function to read JSON category files from the Bronze bucket, convert them into Parquet format and store them in Silver S3.

4. Silver Layer – Amazon S3: Created the destination bucket yt-data-pipeline-silver47744 to store cleaned and transformed Parquet files.

5. CSV Transformation – AWS Glue: Planned to use AWS Glue with PySpark to read CSV files from Bronze S3, perform data cleaning (null values, duplicates and data types), and convert them into Parquet format.

6. AWS Glue Database: Planned to create a Glue Database and use Glue Crawlers to detect schemas and register tables in the AWS Glue Data Catalog.

7. Amazon Athena: Planned to use Athena to execute SQL queries on Parquet data stored in the Silver bucket and analyze YouTube trending statistics.

Current focus: Setting up AWS Glue for CSV-to-Parquet transformation.

Steps Completed / Covered So Far
Data Collection: Downloaded the Kaggle YouTube Trending Dataset (CSV and JSON for 10 countries). Why: it gives historical data to build and test the pipeline before relying on the live API.
Bronze Layer (S3): Created yt-data-pipeline-brozne47744 and organized raw files into country-wise folders. Why: raw data is stored untouched so you can always reprocess it if the cleaning logic changes.
IAM Roles & Permissions: Created yt-data-pipeline-role with access to S3, Lambda, Glue, SNS and Athena. Why: each service needs explicit permission to talk to the others, and a role avoids hardcoding credentials.
Data Ingestion (Lambda): A Lambda calls the YouTube Data API and writes the results to Bronze. Why: it replaces manual Kaggle downloads with fresh data on a schedule.
Silver Layer (S3): Created yt-data-pipeline-silver47744 for cleaned data in Parquet. Why: Parquet is columnar and compressed, so queries are faster and cheaper.
JSON Transformation (Lambda): Converts the category JSON mappings to Parquet in Silver. Why: the files are small, so Lambda is cheaper and quicker here than Spark.
CSV Transformation (Glue + PySpark): Cleans the large CSV files (types, nulls, duplicates) and writes Parquet. Why: Spark scales to big datasets, which Lambda cannot handle well.
Glue Data Catalog: Glue Crawlers and a Glue Database to register schemas. Why: Athena needs the catalog to know the table structure.
Data Quality Checks: Validates Silver data (row count, nulls, schema, freshness) before Gold. Why: it stops bad data from reaching dashboards.
Gold Layer (S3): Created yt-data-pipeline-gold47744 for aggregated analytics tables. Why: business users get ready-to-query data instead of raw records.
Step Functions: A state machine runs Ingestion → Wait → parallel Silver transforms → Data Quality → Gold → Notification. Why: it handles ordering, retries and parallel steps in one place, with a visual run history.
SNS: Success and failure notification paths. Why: you find out about a failure immediately instead of discovering it later.
Remaining / To Cover
Gold aggregation (Glue): Build trending_analytics, channel_analytics and category_analytics.
Athena + QuickSight: Query the Gold tables with SQL and build dashboards.
EventBridge + CloudWatch: Schedule the pipeline automatically and monitor logs.