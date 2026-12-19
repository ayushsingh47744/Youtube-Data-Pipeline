import time
import boto3
import pandas as pd
import streamlit as st
import subprocess
import tempfile
import logging
import os

from pathlib import Path
from botocore.config import Config


# 1. Logging Configuration

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


# 2. AWS Configuration

REGION = "ap-southeast-2"

DATABASE = "yt-data-pipeline-gold47744"

WORKGROUP = "tubeinsights-dashboard"

OUTPUT = (
    "s3://yt-data-pipeline47744-glue-athena-query-result/"
    "tubeinsights/"
)


# 3. Gold Layer Tables

QUERIES = {
    "Daily": (
        "trending_analytics",
        "region, trending_date_parsed"
    ),
    "Categories": (
        "category_analytics",
        "region, trending_date_parsed, category_id"
    ),
    "Channels": (
        "channel_analytics",
        "region, channel_title"
    ),
}


# 4. AWS Connection

def get_aws_session():

    return boto3.Session(
        region_name=REGION
    )


# 5. Load Gold Layer Data

@st.cache_data(
    ttl=1800,
    max_entries=3,
    show_spinner="Reading the Gold layer..."
)
def load(section):

    start = time.monotonic()

    if section not in QUERIES:
        raise ValueError("Invalid dashboard section")

    config = Config(
        connect_timeout=10,
        read_timeout=30,
        retries={
            "total_max_attempts": 2
        }
    )

    session = get_aws_session()

    athena = session.client(
        "athena",
        config=config
    )

    table, keys = QUERIES[section]


    # 6. SQL Query with Deduplication

    sql = f"""
        WITH ranked AS (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY {keys}
                    ORDER BY "_aggregated_at" DESC
                ) AS rn
            FROM {table}
        )

        SELECT *
        FROM ranked
        WHERE rn = 1
    """

    print(
        "[1] Starting Athena query:",
        table,
        flush=True
    )


    # 7. Execute Query Using Dedicated Workgroup

    response = athena.start_query_execution(
        QueryString=sql,

        QueryExecutionContext={
            "Database": DATABASE
        },

        ResultConfiguration={
            "OutputLocation": OUTPUT
        },

        WorkGroup=WORKGROUP
    )

    query_id = response["QueryExecutionId"]

    print(
        "[2] Athena query submitted",
        flush=True
    )


    # 8. Wait for Query Completion

    deadline = time.monotonic() + 60

    while True:

        result = athena.get_query_execution(
            QueryExecutionId=query_id
        )["QueryExecution"]

        status = result["Status"]["State"]

        if status == "SUCCEEDED":
            break

        if status in ("FAILED", "CANCELLED"):

            reason = result["Status"].get(
                "StateChangeReason",
                status
            )

            logger.error(
                "Athena query failed: %s",
                reason
            )

            raise RuntimeError(
                "Athena query failed"
            )

        if time.monotonic() >= deadline:

            athena.stop_query_execution(
                QueryExecutionId=query_id
            )

            raise TimeoutError(
                "Athena query timed out"
            )

        time.sleep(1)

    print(
        "[3] Athena query succeeded",
        flush=True
    )


    # 9. Validate Query Result Location

    location = result[
        "ResultConfiguration"
    ]["OutputLocation"]

    if not location.startswith(OUTPUT):
        raise RuntimeError(
            "Unexpected Athena result location"
        )

    print(
        "[4] Downloading analytics data...",
        flush=True
    )


    # 10. Download Query Results Using AWS CLI

    with tempfile.TemporaryDirectory() as temp_dir:

        file_path = (
            Path(temp_dir) / "athena_result.csv"
        )

        try:

            subprocess.run(
                [
                    "aws",
                    "s3",
                    "cp",
                    location,
                    str(file_path),
                    "--region",
                    REGION,
                    "--cli-connect-timeout",
                    "10",
                    "--cli-read-timeout",
                    "15",
                    "--no-progress"
                ],
                check=True,
                timeout=120,
                capture_output=True,
                text=True,
                env={
                    **os.environ,
                    "AWS_PAGER": ""
                }
            )

        except subprocess.TimeoutExpired as error:

            raise TimeoutError(
                "S3 download exceeded 120 seconds"
            ) from error

        except subprocess.CalledProcessError as error:

            logger.error(
                "AWS CLI download failed with exit code %s",
                error.returncode
            )

            raise RuntimeError(
                "Failed to download Athena results"
            ) from error

        except FileNotFoundError as error:

            raise RuntimeError(
                "AWS CLI is not installed"
            ) from error


        # 11. Validate Downloaded File

        if not file_path.exists():

            raise FileNotFoundError(
                "Athena result file not found"
            )

        if file_path.stat().st_size == 0:

            raise ValueError(
                "Athena returned an empty file"
            )

        print(
            "[5] CSV downloaded:",
            file_path.stat().st_size,
            "bytes",
            flush=True
        )


        # 12. Convert CSV to Pandas DataFrame

        df = pd.read_csv(
            file_path,
            low_memory=False
        )


    # 13. Remove Temporary Ranking Column

    df = df.drop(
        columns=["rn"],
        errors="ignore"
    )

    print(
        "[6] Records loaded:",
        len(df),
        flush=True
    )

    print(
        "[7] Total loading time:",
        round(time.monotonic() - start, 2),
        "seconds",
        flush=True
    )

    return df