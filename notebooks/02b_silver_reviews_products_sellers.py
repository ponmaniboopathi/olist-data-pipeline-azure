# ============================================================
# NOTEBOOK 02b: Silver — Reviews + Products + Sellers
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, when, lit, trim, lower, upper,
    current_timestamp, length, coalesce, regexp_replace
)
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number
from pyspark.sql.types import IntegerType, DoubleType
import logging, time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("silver_supporting")

spark = SparkSession.builder.appName("OlistSilverSupporting").getOrCreate()

dbutils.widgets.text("batch_id",    "")
dbutils.widgets.text("bronze_base", "abfss://bronze@<storage>.dfs.core.windows.net/olist/")
dbutils.widgets.text("silver_base", "abfss://silver@<storage>.dfs.core.windows.net/olist/")

BATCH_ID    = dbutils.widgets.get("batch_id")
BRONZE_BASE = dbutils.widgets.get("bronze_base")
SILVER_BASE = dbutils.widgets.get("silver_base")


# ============================================================
# SECTION A: REVIEWS
# Known issues from profiling:
#   - review_comment_title:   87,656 nulls (84% missing — expected, optional)
#   - review_comment_message: 58,247 nulls (56% missing — expected, optional)
#   - review_id: 814 DUPLICATES → must dedup (keep latest answer)
#   - review_score: 1-5 range — validate
# ============================================================

logger.info("Processing: reviews")
start = time.time()

reviews_raw = spark.read.format("delta") \
    .load(f"{BRONZE_BASE}reviews/") \
    .filter(col("_batch_id") == BATCH_ID)

raw_reviews_count = reviews_raw.count()

# DQ Rule 1: review_id must not be null (hard fail)
null_review_ids = reviews_raw.filter(col("review_id").isNull()).count()
if null_review_ids > 0:
    raise ValueError(f"CRITICAL: {null_review_ids} reviews with null review_id.")

# DQ Rule 2: review_score must be 1-5
invalid_scores = reviews_raw.filter(
    col("review_score").isNull() | (col("review_score") < 1) | (col("review_score") > 5)
).count()

# Dedup: 814 duplicate review_ids found in profiling
# Keep the row with the latest review_answer_timestamp
window_reviews = Window.partitionBy("review_id") \
    .orderBy(col("review_answer_timestamp").desc())
reviews_deduped = reviews_raw \
    .withColumn("_rn", row_number().over(window_reviews)) \
    .filter(col("_rn") == 1).drop("_rn")

dup_reviews = raw_reviews_count - reviews_deduped.count()
logger.info(f"Reviews: removed {dup_reviews} duplicates (kept latest answer per review_id)")

reviews_silver = reviews_deduped \
    .filter(
        col("review_score").isNotNull() &
        (col("review_score") >= 1) &
        (col("review_score") <= 5)
    ) \
    .withColumn("review_score",           col("review_score").cast(IntegerType())) \
    .withColumn("review_creation_date",   to_timestamp(col("review_creation_date"))) \
    .withColumn("review_answer_timestamp", to_timestamp(col("review_answer_timestamp"))) \
    \
    .withColumn("review_comment_title",
        when(col("review_comment_title").isNull() | (trim(col("review_comment_title")) == ""),
             lit(None))
        .otherwise(trim(col("review_comment_title")))) \
    \
    .withColumn("review_comment_message",
        when(col("review_comment_message").isNull() | (trim(col("review_comment_message")) == ""),
             lit(None))
        .otherwise(trim(col("review_comment_message")))) \
    \
    .withColumn("has_comment",
        when(col("review_comment_message").isNotNull(), lit(True))
        .otherwise(lit(False))) \
    \
    .withColumn("comment_length",
        when(col("review_comment_message").isNotNull(),
             length(col("review_comment_message")))
        .otherwise(lit(0))) \
    \
    .withColumn("sentiment_bucket",
        when(col("review_score") >= 4, lit("positive"))
        .when(col("review_score") == 3,  lit("neutral"))
        .otherwise(lit("negative"))) \
    \
    .withColumn("response_time_hours",
        when(col("review_answer_timestamp").isNotNull(),
             (col("review_answer_timestamp").cast("long") -
              col("review_creation_date").cast("long")) / 3600)
        .otherwise(lit(None))) \
    \
    .withColumn("review_year_month",
        col("review_creation_date").cast("string").substr(1, 7)) \
    \
    .withColumn("_transformed_at", current_timestamp()) \
    .withColumn("_batch_id", lit(BATCH_ID)) \
    .select(
        "review_id", "order_id", "review_score",
        "review_comment_title", "review_comment_message",
        "has_comment", "comment_length", "sentiment_bucket",
        "review_creation_date", "review_answer_timestamp",
        "response_time_hours", "review_year_month",
        "_transformed_at", "_batch_id"
    )

reviews_silver.write.format("delta").mode("append") \
    .partitionBy("review_year_month") \
    .option("mergeSchema", "true") \
    .save(f"{SILVER_BASE}reviews/")

spark.sql(f"""
    INSERT INTO pipeline_control.dq_log
    (batch_id, layer, source_name, raw_count, null_key_count, duplicate_count, clean_count, dq_rules_failed)
    VALUES ('{BATCH_ID}', 'silver', 'reviews', {raw_reviews_count}, {null_review_ids},
            {dup_reviews}, {reviews_silver.count()},
            '{"invalid_score" if invalid_scores > 0 else ""}')
""")
logger.info(f"Reviews silver done in {round(time.time()-start,2)}s")


# ============================================================
# SECTION B: PRODUCTS
# Known issues from profiling:
#   - product_category_name: 610 nulls → fill as 'unknown'
#   - name_length, description_length, photos_qty: 610 nulls (same rows)
#   - weight_g, dimensions: 2 nulls → fill with median
#   - product_id: no duplicates ✓
# ============================================================

logger.info("Processing: products")
start = time.time()

products_raw = spark.read.format("delta") \
    .load(f"{BRONZE_BASE}products/") \
    .filter(col("_batch_id") == BATCH_ID)

raw_prod_count = products_raw.count()

# Load category translation for English names
cat_trans = spark.read.format("delta") \
    .load(f"{BRONZE_BASE}category_translation/") \
    .filter(col("_batch_id") == BATCH_ID) \
    .select("product_category_name", "product_category_name_english")

# Compute medians for imputation
medians = products_raw.approxQuantile(
    ["product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"],
    [0.5], 0.01
)
median_weight = medians[0][0]
median_length = medians[1][0]
median_height = medians[2][0]
median_width  = medians[3][0]

null_cat = products_raw.filter(col("product_category_name").isNull()).count()

products_silver = products_raw \
    .withColumn("product_category_name",
        coalesce(lower(trim(col("product_category_name"))), lit("unknown"))) \
    .withColumn("product_weight_g",
        coalesce(col("product_weight_g").cast(DoubleType()), lit(median_weight))) \
    .withColumn("product_length_cm",
        coalesce(col("product_length_cm").cast(DoubleType()), lit(median_length))) \
    .withColumn("product_height_cm",
        coalesce(col("product_height_cm").cast(DoubleType()), lit(median_height))) \
    .withColumn("product_width_cm",
        coalesce(col("product_width_cm").cast(DoubleType()), lit(median_width))) \
    .withColumn("product_name_lenght",    col("product_name_lenght").cast(IntegerType())) \
    .withColumn("product_description_lenght", col("product_description_lenght").cast(IntegerType())) \
    .withColumn("product_photos_qty",     col("product_photos_qty").cast(IntegerType())) \
    .withColumn("volume_cm3",
        col("product_length_cm") * col("product_height_cm") * col("product_width_cm")) \
    .join(cat_trans, on="product_category_name", how="left") \
    .withColumn("category_english",
        coalesce(col("product_category_name_english"), col("product_category_name"))) \
    .withColumn("_transformed_at", current_timestamp()) \
    .withColumn("_batch_id", lit(BATCH_ID)) \
    .select(
        "product_id", "product_category_name", "category_english",
        "product_name_lenght", "product_description_lenght", "product_photos_qty",
        "product_weight_g", "product_length_cm", "product_height_cm",
        "product_width_cm", "volume_cm3",
        "_transformed_at", "_batch_id"
    )

products_silver.write.format("delta").mode("overwrite") \
    .option("mergeSchema", "true") \
    .save(f"{SILVER_BASE}products/")

spark.sql(f"""
    INSERT INTO pipeline_control.dq_log
    (batch_id, layer, source_name, raw_count, null_key_count, duplicate_count, clean_count, dq_rules_failed)
    VALUES ('{BATCH_ID}', 'silver', 'products', {raw_prod_count}, {null_cat}, 0, {products_silver.count()}, '')
""")
logger.info(f"Products silver done in {round(time.time()-start,2)}s")


# ============================================================
# SECTION C: SELLERS
# Known issues: no nulls, no duplicates ✓
# Standardize city names (mixed case, some have typos)
# ============================================================

logger.info("Processing: sellers")
start = time.time()

sellers_raw = spark.read.format("delta") \
    .load(f"{BRONZE_BASE}sellers/") \
    .filter(col("_batch_id") == BATCH_ID)

sellers_silver = sellers_raw \
    .withColumn("seller_city",
        lower(trim(regexp_replace(col("seller_city"), r"\s+", " ")))) \
    .withColumn("seller_state", upper(trim(col("seller_state")))) \
    .withColumn("seller_zip_code_prefix",
        col("seller_zip_code_prefix").cast("string")) \
    .withColumn("_transformed_at", current_timestamp()) \
    .withColumn("_batch_id", lit(BATCH_ID)) \
    .select("seller_id", "seller_zip_code_prefix", "seller_city", "seller_state",
            "_transformed_at", "_batch_id")

sellers_silver.write.format("delta").mode("overwrite") \
    .option("mergeSchema", "true") \
    .save(f"{SILVER_BASE}sellers/")

logger.info(f"Sellers silver done in {round(time.time()-start,2)}s")
dbutils.notebook.exit("SUCCESS")
