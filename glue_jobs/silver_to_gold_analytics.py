import sys

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ============================================================
# 1. JOB SETUP
# ============================================================

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "silver_database",
    "gold_bucket",
    "gold_database"
])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set(
    "spark.sql.sources.partitionOverwriteMode",
    "static"
)

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

logger = glueContext.get_logger()


# ============================================================
# 2. CONFIGURATION
# ============================================================

SILVER_DB = args["silver_database"]
GOLD_BUCKET = args["gold_bucket"]
GOLD_DB = args["gold_database"]

SILVER_TABLE = "validation_statistics_validation"
REFERENCE_TABLE = "clean_reference_data"

GOLD_BASE_PATH = (
    f"s3://{GOLD_BUCKET}/youtube/"
)

EXPECTED_REGIONS = {
    "ca", "de", "fr", "gb", "in",
    "jp", "kr", "mx", "ru", "us"
}

logger.info("Starting Silver to Gold transformation")
logger.info(f"Silver database: {SILVER_DB}")
logger.info(f"Silver table: {SILVER_TABLE}")
logger.info(f"Gold database: {GOLD_DB}")
logger.info(f"Gold validation path: {GOLD_BASE_PATH}")


# ============================================================
# 3. READ CORRECTED SILVER DATA
# ============================================================

logger.info("Reading corrected Silver statistics...")

stats_dyf = glueContext.create_dynamic_frame.from_catalog(
    database=SILVER_DB,
    table_name=SILVER_TABLE,
    transformation_ctx="validation_stats"
)

stats_df = stats_dyf.toDF()

stats_df = (
    stats_df
    .withColumn(
        "region",
        F.lower(F.trim(F.col("region")))
    )
    .withColumn(
        "category_id",
        F.col("category_id").cast("long")
    )
)

stats_df = stats_df.cache()

total_records = stats_df.count()

logger.info(f"Total Silver records: {total_records}")


# ============================================================
# 4. DATA QUALITY VALIDATION
# ============================================================

if total_records == 0:
    raise ValueError("Silver table is empty")

required_columns = {
    "video_id",
    "region",
    "trending_date_parsed",
    "channel_title",
    "category_id",
    "views",
    "likes",
    "dislikes",
    "comment_count",
    "like_ratio",
    "engagement_rate"
}

missing_columns = required_columns - set(stats_df.columns)

if missing_columns:
    raise ValueError(
        f"Missing required columns: {missing_columns}"
    )

actual_regions = {
    row["region"]
    for row in stats_df.select("region").distinct().collect()
}

missing_regions = EXPECTED_REGIONS - actual_regions

if missing_regions:
    raise ValueError(
        f"Missing regions: {missing_regions}"
    )

logger.info(f"Available regions: {actual_regions}")


# Check invalid records

invalid_records = stats_df.filter(
    F.col("video_id").isNull()
    | (F.trim(F.col("video_id")) == "")
    | F.col("region").isNull()
    | F.col("trending_date_parsed").isNull()
    | F.col("views").isNull()
    | (F.col("views") < 0)
).count()

if invalid_records > 0:
    raise ValueError(
        f"Invalid Silver records found: {invalid_records}"
    )


# Check duplicate records

duplicate_count = (
    stats_df
    .groupBy(
        "video_id",
        "region",
        "trending_date_parsed"
    )
    .count()
    .filter(F.col("count") > 1)
    .count()
)

if duplicate_count > 0:
    raise ValueError(
        f"Duplicate groups found: {duplicate_count}"
    )

logger.info("Data quality validation passed")
logger.info("All 10 expected regions available")
logger.info("No duplicate groups found")


# ============================================================
# 5. READ CATEGORY REFERENCE DATA
# ============================================================

logger.info("Reading category reference data...")

ref_dyf = glueContext.create_dynamic_frame.from_catalog(
    database=SILVER_DB,
    table_name=REFERENCE_TABLE,
    transformation_ctx="validation_reference"
)

ref_df = ref_dyf.toDF()

logger.info(f"Reference columns: {ref_df.columns}")

if "region" not in ref_df.columns:
    raise ValueError(
        "Region column missing in reference table"
    )

if "id" not in ref_df.columns:
    raise ValueError(
        "Category ID missing in reference table"
    )


# Identify category title column

if "snippet.title" in ref_df.columns:
    title_column = F.col("`snippet.title`")

elif "snippet_title" in ref_df.columns:
    title_column = F.col("snippet_title")

elif "snippet" in ref_df.columns:
    title_column = F.col("snippet.title")

else:
    raise ValueError(
        f"Category title column not found: {ref_df.columns}"
    )


# Create region-wise category lookup

category_lookup = (
    ref_df
    .select(
        F.lower(
            F.trim(F.col("region"))
        ).alias("region"),

        F.col("id")
        .cast("long")
        .alias("category_id"),

        F.trim(title_column)
        .alias("category_name")
    )
    .filter(
        F.col("category_id").isNotNull()
        & F.col("region").isNotNull()
        & F.col("category_name").isNotNull()
        & (F.col("category_name") != "")
    )
    .groupBy("region", "category_id")
    .agg(
        F.min("category_name").alias("category_name")
    )
)

logger.info(
    f"Category lookup records: {category_lookup.count()}"
)


# ============================================================
# 6. JOIN STATISTICS WITH CATEGORY DATA
# ============================================================

logger.info("Joining statistics and category data...")

enriched_df = (
    stats_df
    .join(
        F.broadcast(category_lookup),
        on=["region", "category_id"],
        how="left"
    )
    .fillna(
        {"category_name": "Unknown"}
    )
    .cache()
)

joined_records = enriched_df.count()

if joined_records != total_records:
    raise ValueError(
        "Record count changed after category join"
    )

unknown_count = enriched_df.filter(
    F.col("category_name") == "Unknown"
).count()

logger.info(f"Records after join: {joined_records}")
logger.info(f"Unknown category records: {unknown_count}")

stats_df.unpersist()


# ============================================================
# 7. GOLD TABLE 1 - TRENDING ANALYTICS
# ============================================================

logger.info("Building trending analytics...")

trending = (
    enriched_df
    .groupBy(
        "region",
        "trending_date_parsed"
    )
    .agg(
        F.count("video_id")
        .alias("total_videos"),

        F.sum("views")
        .alias("total_views"),

        F.sum("likes")
        .alias("total_likes"),

        F.sum("dislikes")
        .alias("total_dislikes"),

        F.sum("comment_count")
        .alias("total_comments"),

        F.round(F.avg("views"), 4)
        .alias("avg_views_per_video"),

        F.round(F.avg("like_ratio"), 4)
        .alias("avg_like_ratio"),

        F.round(F.avg("engagement_rate"), 4)
        .alias("avg_engagement_rate"),

        F.max("views")
        .alias("max_views"),

        F.countDistinct("channel_title")
        .alias("unique_channels"),

        F.countDistinct("category_id")
        .alias("unique_categories")
    )
    .withColumn(
        "_aggregated_at",
        F.current_timestamp()
    )
)


# ============================================================
# 8. GOLD TABLE 2 - CHANNEL ANALYTICS
# ============================================================

logger.info("Building channel analytics...")

channel = (
    enriched_df
    .groupBy(
        "channel_title",
        "region"
    )
    .agg(
        F.countDistinct("video_id")
        .alias("total_videos"),

        F.sum("views")
        .alias("total_views"),

        F.sum("likes")
        .alias("total_likes"),

        F.sum("comment_count")
        .alias("total_comments"),

        F.round(F.avg("views"), 4)
        .alias("avg_views_per_video"),

        F.round(F.avg("engagement_rate"), 4)
        .alias("avg_engagement_rate"),

        F.max("views")
        .alias("peak_views"),

        F.count("trending_date_parsed")
        .alias("times_trending"),

        F.min("trending_date_parsed")
        .alias("first_trending"),

        F.max("trending_date_parsed")
        .alias("last_trending"),

        F.sort_array(
            F.collect_set("category_name")
        ).alias("categories")
    )
)


# Rank channels within each region

window_rank = (
    Window
    .partitionBy("region")
    .orderBy(
        F.col("total_views").desc(),
        F.col("channel_title").asc()
    )
)

channel = (
    channel
    .withColumn(
        "rank_in_region",
        F.row_number().over(window_rank)
    )
    .withColumn(
        "_aggregated_at",
        F.current_timestamp()
    )
)


# ============================================================
# 9. GOLD TABLE 3 - CATEGORY ANALYTICS
# ============================================================

logger.info("Building category analytics...")

category = (
    enriched_df
    .groupBy(
        "category_name",
        "category_id",
        "region",
        "trending_date_parsed"
    )
    .agg(
        F.count("video_id")
        .alias("video_count"),

        F.sum("views")
        .alias("total_views"),

        F.sum("likes")
        .alias("total_likes"),

        F.sum("comment_count")
        .alias("total_comments"),

        F.round(F.avg("engagement_rate"), 4)
        .alias("avg_engagement_rate"),

        F.countDistinct("channel_title")
        .alias("unique_channels")
    )
)


# Calculate category view share

window_total = Window.partitionBy(
    "region",
    "trending_date_parsed"
)

category = category.withColumn(
    "_daily_total_views",
    F.sum("total_views").over(window_total)
)

category = (
    category
    .withColumn(
        "view_share_pct",
        F.when(
            F.col("_daily_total_views") > 0,
            F.round(
                F.col("total_views")
                / F.col("_daily_total_views") * 100,
                2
            )
        ).otherwise(0.0)
    )
    .drop("_daily_total_views")
    .withColumn(
        "_aggregated_at",
        F.current_timestamp()
    )
)


# ============================================================
# 10. GOLD DATA VALIDATION
# ============================================================

trending = trending.cache()
channel = channel.cache()
category = category.cache()

def validate_gold(df, table_name):

    record_count = df.count()

    if record_count == 0:
        raise ValueError(
            f"{table_name} is empty"
        )

    regions = {
        row["region"]
        for row in df.select("region").distinct().collect()
    }

    missing = EXPECTED_REGIONS - regions

    if missing:
        raise ValueError(
            f"{table_name} missing regions: {missing}"
        )

    logger.info(
        f"{table_name}: {record_count} records, "
        f"{len(regions)} regions"
    )


validate_gold(trending, "trending_analytics")
validate_gold(channel, "channel_analytics")
validate_gold(category, "category_analytics")


# Verify daily aggregation count

aggregated_count = trending.agg(
    F.sum("total_videos").alias("total")
).first()["total"]

if aggregated_count != total_records:
    raise ValueError(
        "Silver and Gold video counts do not match"
    )

logger.info("Gold validation passed")


# ============================================================
# 11. WRITE GOLD DATA - OVERWRITE MODE
# ============================================================

def write_gold(df, table_name):

    output_path = f"{GOLD_BASE_PATH}{table_name}/"

    logger.info(f"Writing {table_name} to {output_path}")

    (
        df
        .repartition(10, "region")
        .write
        .mode("overwrite")
        .partitionBy("region")
        .option("compression", "snappy")
        .parquet(output_path)
    )

    logger.info(
        f"Successfully written {table_name}"
    )


write_gold(trending, "trending_analytics")

write_gold(channel, "channel_analytics")

write_gold(category, "category_analytics")


# ============================================================
# 12. CLEANUP AND JOB COMPLETION
# ============================================================

trending.unpersist()
channel.unpersist()
category.unpersist()
enriched_df.unpersist()

logger.info("===================================")
logger.info("Gold layer build completed")
logger.info(f"Silver records: {total_records}")
logger.info(f"Duplicate groups: {duplicate_count}")
logger.info(f"Regions processed: {len(actual_regions)}")
logger.info(f"Unknown categories: {unknown_count}")
logger.info("===================================")

job.commit()