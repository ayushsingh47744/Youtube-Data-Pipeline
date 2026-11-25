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