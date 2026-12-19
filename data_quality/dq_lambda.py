import os
import json
import logging

from datetime import datetime, timezone

import boto3
import awswrangler as wr


# ============================================================
# 1. LOGGING CONFIGURATION
# ============================================================

logger = logging.getLogger()
logger.setLevel(logging.INFO)


# ============================================================
# 2. AWS CLIENTS
# ============================================================

sns_client = boto3.client("sns")


# ============================================================
# 3. ENVIRONMENT VARIABLES
# ============================================================

DATABASE = "yt-data-pipeline-silver47744"

ATHENA_OUTPUT = os.environ["ATHENA_S3_OUTPUT"]

ATHENA_WORKGROUP = os.environ.get(
    "ATHENA_WORKGROUP",
    "primary"
)

SNS_TOPIC = os.environ.get(
    "SNS_ALERT_TOPIC_ARN",
    ""
)


# ============================================================
# 4. DATA QUALITY THRESHOLDS
# ============================================================

MIN_ROW_COUNT = int(
    os.environ.get("DQ_MIN_ROW_COUNT", "10000")
)

MAX_NULL_PERCENT = float(
    os.environ.get("DQ_MAX_NULL_PERCENT", "5.0")
)

EXPECTED_REGIONS = {
    "us", "gb", "ca", "de", "fr",
    "in", "jp", "kr", "mx", "ru"
}


# ============================================================
# 5. ATHENA QUERY EXECUTION
# ============================================================

def execute_query(query):

    logger.info("Executing Athena query...")

    df = wr.athena.read_sql_query(
        sql=query,
        database=DATABASE,
        s3_output=ATHENA_OUTPUT,
        workgroup=ATHENA_WORKGROUP,
        ctas_approach=False
    )

    return df.to_dict("records")


# ============================================================
# 6. STATISTICS VALIDATION QUERY
# ============================================================

STATISTICS_QUERY = """

WITH daily AS (

    SELECT
        region,
        video_id,
        title,
        channel_title,
        trending_date_parsed,
        category_id,
        views,
        likes,
        dislikes,
        comment_count,
        like_ratio,
        engagement_rate,

        COUNT(*) OVER (
            PARTITION BY
                region,
                video_id,
                trending_date_parsed
        ) AS copies

    FROM clean_statistics

)

SELECT

    region,

    COUNT(*) AS total_records,

    MAX(trending_date_parsed) AS latest_date,

    COUNT_IF(
        copies > 1
    ) AS duplicate_records,

    COUNT_IF(
        video_id IS NULL
        OR TRIM(video_id) = ''
        OR trending_date_parsed IS NULL
        OR views IS NULL
    ) AS invalid_keys,

    COUNT_IF(
        title IS NULL
        OR TRIM(title) = ''
    ) AS missing_titles,

    COUNT_IF(
        channel_title IS NULL
        OR TRIM(channel_title) = ''
    ) AS missing_channels,

    COUNT_IF(
        views < 0
        OR views > 50000000000
        OR likes < 0
        OR dislikes < 0
        OR comment_count < 0
    ) AS invalid_numeric_values,

    COUNT_IF(
        category_id IS NULL
        OR like_ratio IS NULL
        OR engagement_rate IS NULL
    ) AS missing_metrics

FROM daily

GROUP BY region

ORDER BY region

"""


# ============================================================
# 7. REFERENCE DATA VALIDATION QUERY
# ============================================================

REFERENCE_QUERY = """

SELECT

    region,

    COUNT(*) AS total_records,

    COUNT(
        DISTINCT TRY_CAST(id AS BIGINT)
    ) AS unique_category_ids

FROM clean_reference_data

GROUP BY region

ORDER BY region

"""


# ============================================================
# 8. DATA QUALITY CHECKS
# ============================================================

def validate_data(statistics, reference_data):

    checks = []

    def add_check(check_name, passed, value):

        checks.append({
            "check": check_name,
            "passed": bool(passed),
            "value": value
        })

    if MIN_ROW_COUNT < 1:
        raise ValueError("Invalid minimum row count")

    if not 0 <= MAX_NULL_PERCENT <= 100:
        raise ValueError("Invalid null percentage threshold")


    # --------------------------------------------------------
    # Check 1 - Minimum Row Count
    # --------------------------------------------------------

    total_records = sum(
        int(row["total_records"])
        for row in statistics
    )

    add_check(
        "minimum_row_count",
        total_records >= MIN_ROW_COUNT,
        total_records
    )

    logger.info(
        f"Total Silver records: {total_records}"
    )


    # --------------------------------------------------------
    # Check 2 - Statistics Region Availability
    # --------------------------------------------------------

    actual_regions = {
        str(row["region"])
        for row in statistics
    }

    missing_regions = EXPECTED_REGIONS - actual_regions

    add_check(
        "statistics_regions",
        actual_regions == EXPECTED_REGIONS,
        {
            "available_regions": sorted(actual_regions),
            "missing_regions": sorted(missing_regions),
            "total_regions": len(actual_regions)
        }
    )


    # --------------------------------------------------------
    # Check 3 - Reference Region Availability
    # --------------------------------------------------------

    reference_regions = {
        str(row["region"])
        for row in reference_data
    }

    missing_reference_regions = (
        EXPECTED_REGIONS - reference_regions
    )

    add_check(
        "reference_regions",
        reference_regions == EXPECTED_REGIONS,
        {
            "available_regions": sorted(reference_regions),
            "missing_regions": sorted(
                missing_reference_regions
            ),
            "total_regions": len(reference_regions)
        }
    )


    # --------------------------------------------------------
    # Region-wise validation
    # --------------------------------------------------------

    today = datetime.now(timezone.utc).date()

    for row in statistics:

        region = str(row["region"])

        if region not in EXPECTED_REGIONS:
            continue

        record_count = int(row["total_records"])

        logger.info(
            f"Validating region: {region}"
        )


        # ----------------------------------------------------
        # Check 4 - Data Freshness
        # ----------------------------------------------------

        latest_date = str(row["latest_date"])

        try:

            parsed_date = datetime.fromisoformat(
                latest_date
            ).date()

            age_days = (today - parsed_date).days

        except (ValueError, TypeError):

            age_days = -1

        add_check(
            f"{region}_data_freshness",
            0 <= age_days <= 1,
            {
                "latest_date": latest_date,
                "age_days": age_days
            }
        )


        # ----------------------------------------------------
        # Check 5 - Duplicate Records
        # ----------------------------------------------------

        duplicate_count = int(
            row["duplicate_records"]
        )

        add_check(
            f"{region}_duplicate_records",
            duplicate_count == 0,
            duplicate_count
        )


        # ----------------------------------------------------
        # Check 6 - Invalid Primary Attributes
        # ----------------------------------------------------

        invalid_keys = int(
            row["invalid_keys"]
        )

        add_check(
            f"{region}_invalid_keys",
            invalid_keys == 0,
            invalid_keys
        )


        # ----------------------------------------------------
        # Check 7 - Invalid Numeric Values
        # ----------------------------------------------------

        invalid_numeric = int(
            row["invalid_numeric_values"]
        )

        add_check(
            f"{region}_invalid_numeric_values",
            invalid_numeric == 0,
            invalid_numeric
        )


        # ----------------------------------------------------
        # Check 8 - Missing Calculated Metrics
        # ----------------------------------------------------

        missing_metrics = int(
            row["missing_metrics"]
        )

        add_check(
            f"{region}_missing_metrics",
            missing_metrics == 0,
            missing_metrics
        )


        # ----------------------------------------------------
        # Check 9 - Title Null Percentage
        # ----------------------------------------------------

        title_null_pct = (
            int(row["missing_titles"])
            / record_count
        ) * 100

        add_check(
            f"{region}_title_null_percentage",
            title_null_pct <= MAX_NULL_PERCENT,
            round(title_null_pct, 4)
        )


        # ----------------------------------------------------
        # Check 10 - Channel Null Percentage
        # ----------------------------------------------------

        channel_null_pct = (
            int(row["missing_channels"])
            / record_count
        ) * 100

        add_check(
            f"{region}_channel_null_percentage",
            channel_null_pct <= MAX_NULL_PERCENT,
            round(channel_null_pct, 4)
        )


    # --------------------------------------------------------
    # Check 11 - Reference Data Validation
    # --------------------------------------------------------

    for row in reference_data:

        region = str(row["region"])

        if region not in EXPECTED_REGIONS:
            continue

        total_categories = int(
            row["total_records"]
        )

        unique_categories = int(
            row["unique_category_ids"]
        )

        add_check(
            f"{region}_reference_category_ids",
            total_categories == unique_categories
            and unique_categories > 0,
            {
                "total_categories": total_categories,
                "unique_categories": unique_categories
            }
        )

    return checks


# ============================================================
# 9. SNS FAILURE NOTIFICATION
# ============================================================

def send_alert(failed_checks):

    if not SNS_TOPIC:

        logger.warning(
            "SNS topic is not configured"
        )

        return False

    try:

        message = {
            "pipeline": "YouTube Data Pipeline",
            "status": "FAILED",
            "database": DATABASE,
            "timestamp": datetime.now(
                timezone.utc
            ).isoformat(),
            "failed_checks": failed_checks
        }

        sns_client.publish(
            TopicArn=SNS_TOPIC,
            Subject="[YT Pipeline] Data Quality Failed",
            Message=json.dumps(
                message,
                indent=2,
                default=str
            )
        )

        logger.info(
            "SNS notification published successfully"
        )

        return True

    except Exception:

        logger.exception(
            "Failed to publish SNS notification"
        )

        return False


# ============================================================
# 10. MAIN LAMBDA HANDLER
# ============================================================

def lambda_handler(event, context):

    logger.info(
        "Starting YouTube Pipeline Data Quality Checks"
    )

    try:

        # Read aggregate statistics from Athena

        statistics = execute_query(
            STATISTICS_QUERY
        )

        logger.info(
            f"Statistics regions found: {len(statistics)}"
        )


        # Read aggregate reference data

        reference_data = execute_query(
            REFERENCE_QUERY
        )

        logger.info(
            f"Reference regions found: {len(reference_data)}"
        )


        # Perform all quality checks

        checks = validate_data(
            statistics,
            reference_data
        )

    except Exception as error:

        logger.exception(
            "Data quality execution failed"
        )

        checks = [{
            "check": "query_or_configuration_error",
            "passed": False,
            "value": (
                f"{type(error).__name__} - "
                "See CloudWatch logs"
            )
        }]


    # --------------------------------------------------------
    # Calculate Final Results
    # --------------------------------------------------------

    failed_checks = [
        check
        for check in checks
        if not check["passed"]
    ]

    total_checks = len(checks)

    passed_checks = (
        total_checks - len(failed_checks)
    )

    overall_passed = len(failed_checks) == 0


    # --------------------------------------------------------
    # Log Individual Results
    # --------------------------------------------------------

    for check in checks:

        status = (
            "PASS"
            if check["passed"]
            else "FAIL"
        )

        logger.info(
            f"{check['check']} | "
            f"{status} | "
            f"{check['value']}"
        )


    # --------------------------------------------------------
    # Final Summary
    # --------------------------------------------------------

    logger.info(
        "========================================"
    )

    logger.info(
        f"Total checks: {total_checks}"
    )

    logger.info(
        f"Passed checks: {passed_checks}"
    )

    logger.info(
        f"Failed checks: {len(failed_checks)}"
    )

    logger.info(
        f"Overall quality passed: {overall_passed}"
    )

    logger.info(
        "========================================"
    )


    # --------------------------------------------------------
    # Step Functions Compatible Response
    # --------------------------------------------------------

    response = {
        "quality_passed": bool(overall_passed),
        "checks_passed": int(passed_checks),
        "checks_total": int(total_checks),
        "checks_failed": int(len(failed_checks)),
        "failed_checks": failed_checks,
        "details": checks
    }


    # Send SNS alert only when checks fail

    if not overall_passed:

        response["alert_published"] = send_alert(
            failed_checks
        )

    return response