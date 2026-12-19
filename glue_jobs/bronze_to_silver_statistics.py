
import sys
import re
import boto3

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 1. Initialize Glue Job

args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "bronze_database",
        "bronze_table",
        "silver_bucket",
        "silver_database",
        "silver_table"
    ]
)

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.ansi.enabled", "false")

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

logger = glueContext.get_logger()
s3 = boto3.client("s3")

# 2. Configuration

BRONZE_BUCKET = "yt-data-pipeline-brozne47744"
BRONZE_PREFIX = "youtube/raw_statistics/"

SILVER_PATH = (
    f"s3://{args['silver_bucket']}/"
    "youtube/statistics_validation/"
)

REGIONS = [
    "ca", "de", "fr", "gb", "in",
    "jp", "kr", "mx", "ru", "us"
]

FIELDS = [
    "video_id",
    "trending_date",
    "title",
    "channel_title",
    "category_id",
    "publish_time",
    "tags",
    "views",
    "likes",
    "dislikes",
    "comment_count",
    "thumbnail_link",
    "comments_disabled",
    "ratings_disabled",
    "video_error_or_removed",
    "description"
]

frames = []
json_paths = []

# 3. Discover CSV and JSON Files

paginator = s3.get_paginator("list_objects_v2")

for page in paginator.paginate(
    Bucket=BRONZE_BUCKET,
    Prefix=BRONZE_PREFIX
):
    for obj in page.get("Contents", []):

        key = obj["Key"]

        match = re.search(
            r"/region=([^/]+)/", key
        )

        if not match:
            continue

        region = match.group(1).lower()

        if region not in REGIONS:
            continue

        path = f"s3://{BRONZE_BUCKET}/{key}"

        # 4. Read Historical CSV Data

        if key.lower().endswith(".csv"):

            logger.info(f"Reading CSV: {path}")

            raw = (
                spark.read
                .option("header", "true")
                .option("encoding", "UTF-8")
                .option("multiLine", "true")
                .option("quote", '"')
                .option("escape", '"')
                .option("mode", "FAILFAST")
                .csv(path)
            )

            missing = set(FIELDS) - set(raw.columns)

            if missing:
                raise ValueError(
                    f"{key}: Missing columns {missing}"
                )

            raw = raw.select(
                *[
                    F.col(c).cast("string").alias(c)
                    for c in FIELDS
                ]
            )

            raw = (
                raw
                .withColumn("region", F.lit(region))
                .withColumn(
                    "trending_date_parsed",
                    F.expr(
                        "cast(try_to_timestamp("
                        "trending_date, 'yy.dd.MM') as date)"
                    )
                )
                .withColumn(
                    "_source_timestamp",
                    F.lit(None).cast("timestamp")
                )
            )

            frames.append(raw)

        elif key.lower().endswith(".json"):
            json_paths.append(path)

# 5. Read Live YouTube API JSON

if json_paths:

    logger.info(
        f"Reading {len(json_paths)} JSON files"
    )

    live_raw = (
        spark.read
        .option("multiLine", "true")
        .option("mode", "FAILFAST")
        .json(json_paths)
        .withColumn(
            "_source_file",
            F.input_file_name()
        )
    )

    live = live_raw.withColumn(
        "video",
        F.explode("items")
    )

    live = (
        live
        .withColumn(
            "region",
            F.lower(
                F.regexp_extract(
                    "_source_file",
                    r"/region=([^/]+)/",
                    1
                )
            )
        )
        .withColumn(
            "trending_date_parsed",
            F.to_date(
                F.regexp_extract(
                    "_source_file",
                    r"/date=(\d{4}-\d{2}-\d{2})/",
                    1
                )
            )
        )
    )

    # Safely access optional JSON fields

    def optional_field(path, dtype="string"):

        current = live.schema

        for part in path.split("."):

            if not hasattr(current, "fieldNames"):
                return F.lit(None).cast(dtype)

            if part not in current.fieldNames():
                return F.lit(None).cast(dtype)

            current = current[part].dataType

        return F.col(path).cast(dtype)

    live = live.select(

        optional_field("video.id")
        .alias("video_id"),

        F.date_format(
            "trending_date_parsed",
            "yy.dd.MM"
        ).alias("trending_date"),

        optional_field("video.snippet.title")
        .alias("title"),

        optional_field("video.snippet.channelTitle")
        .alias("channel_title"),

        optional_field("video.snippet.categoryId")
        .alias("category_id"),

        optional_field("video.snippet.publishedAt")
        .alias("publish_time"),

        optional_field("video.snippet.tags")
        .alias("tags"),

        optional_field("video.statistics.viewCount")
        .alias("views"),

        optional_field("video.statistics.likeCount")
        .alias("likes"),

        F.lit(None).cast("string")
        .alias("dislikes"),

        optional_field("video.statistics.commentCount")
        .alias("comment_count"),

        optional_field(
            "video.snippet.thumbnails.default.url"
        ).alias("thumbnail_link"),

        F.lit(None).cast("string")
        .alias("comments_disabled"),

        F.lit(None).cast("string")
        .alias("ratings_disabled"),

        F.lit(None).cast("string")
        .alias("video_error_or_removed"),

        optional_field("video.snippet.description")
        .alias("description"),

        F.col("region"),

        F.col("trending_date_parsed"),

        optional_field(
            "_pipeline_metadata.ingestion_timestamp",
            "timestamp"
        ).alias("_source_timestamp")
    )

    frames.append(live)

# 6. Combine Historical and Live Data

if not frames:
    raise ValueError("No Bronze data found")

df = frames[0]

for frame in frames[1:]:
    df = df.unionByName(
        frame,
        allowMissingColumns=True
    )

# 7. Data Cleaning

df = df.withColumn(
    "video_id",
    F.trim(F.col("video_id"))
)

df = df.filter(
    F.col("video_id").isNotNull()
    & (F.col("video_id") != "")
    & F.col("trending_date_parsed").isNotNull()
    & F.col("region").isin(REGIONS)
)

# Convert Numeric Columns

df = df.withColumn(
    "category_id",
    F.col("category_id").cast("int")
)

for column in [
    "views",
    "likes",
    "dislikes",
    "comment_count"
]:
    df = df.withColumn(
        column,
        F.col(column).cast("long")
    )

# Convert Boolean Columns

for column in [
    "comments_disabled",
    "ratings_disabled",
    "video_error_or_removed"
]:
    df = df.withColumn(
        column,
        F.col(column).cast("boolean")
    )

# Convert Publish Time

df = df.withColumn(
    "publish_time",
    F.expr("try_cast(publish_time as timestamp)")
)

# 8. Remove Duplicate Records

window = Window.partitionBy(
    "video_id",
    "region",
    "trending_date_parsed"
).orderBy(
    F.col("_source_timestamp").desc_nulls_last(),
    F.col("views").desc_nulls_last(),
    F.col("likes").desc_nulls_last(),
    F.col("comment_count").desc_nulls_last()
)

df = (
    df
    .withColumn(
        "_row_number",
        F.row_number().over(window)
    )
    .filter(F.col("_row_number") == 1)
    .drop("_row_number", "_source_timestamp")
)
# 9. Add Processing Metadata

df = (
    df
    .withColumn("_processed_at", F.current_timestamp())
    .withColumn("_job_name", F.lit(args["JOB_NAME"]))
    .withColumn("category_id", F.col("category_id").cast("long"))
    .withColumn("publish_time", F.col("publish_time").cast("string"))

    .withColumn(
        "like_ratio",
        F.when(
            F.col("views") > 0,
            F.round(
                F.coalesce(F.col("likes"), F.lit(0))
                / F.col("views") * 100, 4
            )
        ).otherwise(0.0)
    )

    .withColumn(
        "engagement_rate",
        F.when(
            F.col("views") > 0,
            F.round(
                (
                    F.coalesce(F.col("likes"), F.lit(0))
                    + F.coalesce(F.col("dislikes"), F.lit(0))
                    + F.coalesce(F.col("comment_count"), F.lit(0))
                ) / F.col("views") * 100, 4
            )
        ).otherwise(0.0)
    )
)

df = df.cache()

# 10. Data Quality Validation

total_records = df.count()

if total_records == 0:
    raise ValueError("No valid records after cleaning")

region_summary = df.groupBy("region").agg(
    F.count("*").alias("total_records"),
    F.min("trending_date_parsed").alias("first_date"),
    F.max("trending_date_parsed").alias("latest_date")
)

region_summary.orderBy("region").show(
    20,
    truncate=False
)

available_regions = {
    row["region"]
    for row in region_summary.collect()
}

missing_regions = set(REGIONS) - available_regions

if missing_regions:
    raise ValueError(
        f"Missing regions: {sorted(missing_regions)}"
    )

logger.info(f"Total records: {total_records}")
logger.info(f"Regions: {sorted(available_regions)}")

# 11. Write Parquet to Silver Validation Folder

logger.info(f"Writing data to: {SILVER_PATH}")

(
    df.write
    .mode("overwrite")
    .partitionBy("region")
    .parquet(SILVER_PATH)
)

logger.info("Silver data written successfully")
logger.info(f"Output location: {SILVER_PATH}")

df.unpersist()

# 12. Commit Glue Job

job.commit()

logger.info("Bronze to Silver job completed")
