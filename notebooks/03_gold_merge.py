# ============================================================
# NOTEBOOK 03: Gold Layer — fact_sales + fact_reviews
# Focus: Sales & Revenue + Customer Reviews & Satisfaction
# Uses Delta MERGE for idempotent upserts
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, current_timestamp, when, coalesce,
    round as spark_round, sum as spark_sum, avg as spark_avg,
    count, countDistinct, max as spark_max, min as spark_min,
    first
)
from delta.tables import DeltaTable
import logging, time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("gold_layer")

spark = SparkSession.builder.appName("OlistGold").getOrCreate()

dbutils.widgets.text("batch_id",    "")
dbutils.widgets.text("silver_base", "abfss://silver@<storage>.dfs.core.windows.net/olist/")
dbutils.widgets.text("gold_base",   "abfss://gold@<storage>.dfs.core.windows.net/olist/")

BATCH_ID    = dbutils.widgets.get("batch_id")
SILVER_BASE = dbutils.widgets.get("silver_base")
GOLD_BASE   = dbutils.widgets.get("gold_base")

# ----------------------------------------------------------
# READ SILVER TABLES (this batch's data)
# ----------------------------------------------------------
orders   = spark.read.format("delta").load(f"{SILVER_BASE}orders/")   .filter(col("_batch_id") == BATCH_ID)
items    = spark.read.format("delta").load(f"{SILVER_BASE}order_items/").filter(col("_batch_id") == BATCH_ID)
payments = spark.read.format("delta").load(f"{SILVER_BASE}payments/") .filter(col("_batch_id") == BATCH_ID)
reviews  = spark.read.format("delta").load(f"{SILVER_BASE}reviews/")  .filter(col("_batch_id") == BATCH_ID)
products = spark.read.format("delta").load(f"{SILVER_BASE}products/")  # full dimension
sellers  = spark.read.format("delta").load(f"{SILVER_BASE}sellers/")   # full dimension


# ============================================================
# GOLD TABLE 1: fact_sales
# Grain: one row per order_id
# Combines: orders + items (aggregated) + payments (aggregated)
# Business value: Revenue KPIs, delivery performance, cost analysis
# ============================================================

logger.info("Building: fact_sales")
start = time.time()

# Aggregate items to order level
items_agg = items.groupBy("order_id").agg(
    count("order_item_id")            .alias("total_items"),
    spark_sum("price")                .alias("total_product_value"),
    spark_sum("freight_value")        .alias("total_freight_value"),
    spark_sum("total_item_value")     .alias("total_order_value"),
    spark_avg("price")                .alias("avg_item_price"),
    spark_avg("freight_pct")          .alias("avg_freight_pct"),
    countDistinct("product_id")       .alias("distinct_products"),
    countDistinct("seller_id")        .alias("distinct_sellers"),
    first("product_id")               .alias("primary_product_id"),    # first item's product
    first("seller_id")                .alias("primary_seller_id")
)

# Aggregate payments to order level
# NOTE: One order can have multiple payment rows (split payments / installments)
payments_agg = payments.groupBy("order_id").agg(
    spark_sum("payment_value")        .alias("total_payment_value"),
    spark_max("payment_installments") .alias("max_installments"),
    countDistinct("payment_type")     .alias("payment_method_count"),
    first("payment_type")             .alias("primary_payment_type"),
    # Flag orders using vouchers
    spark_sum(when(col("payment_type") == "voucher", col("payment_value")).otherwise(lit(0)))
                                      .alias("voucher_value")
)

# Join products & sellers for category/location enrichment
items_with_product = items.join(
    products.select("product_id", "category_english", "product_weight_g", "volume_cm3"),
    on="product_id", how="left"
).join(
    sellers.select("seller_id", "seller_state", "seller_city"),
    on="seller_id", how="left"
)

# Get dominant category per order (most expensive product's category)
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, desc
window_cat = Window.partitionBy("order_id").orderBy(desc("price"))
dominant_cat = items_with_product \
    .withColumn("_rn", row_number().over(window_cat)) \
    .filter(col("_rn") == 1) \
    .select("order_id", "category_english", "seller_state", "seller_city") \
    .withColumnRenamed("category_english", "primary_category") \
    .withColumnRenamed("seller_state",     "primary_seller_state") \
    .withColumnRenamed("seller_city",      "primary_seller_city")

# Build fact_sales
fact_sales = orders \
    .join(items_agg,    on="order_id", how="left") \
    .join(payments_agg, on="order_id", how="left") \
    .join(dominant_cat, on="order_id", how="left") \
    \
    .withColumn("revenue",
        spark_round(coalesce(col("total_payment_value"), col("total_order_value")), 2)) \
    \
    .withColumn("is_high_value",
        when(col("revenue") > 500, lit(True)).otherwise(lit(False))) \
    \
    .withColumn("delivery_delay_days",
        when(col("delivery_status") == "late",
             col("actual_delivery_days") - col("estimated_delivery_days"))
        .otherwise(lit(0))) \
    \
    .withColumn("_merged_at",  current_timestamp()) \
    .withColumn("_batch_id",   lit(BATCH_ID)) \
    .withColumn("_is_active",  lit(True)) \
    \
    .select(
        # Keys
        "order_id", "customer_id",
        # Order attributes
        "order_status", "order_purchase_timestamp", "order_year_month",
        # Delivery
        "actual_delivery_days", "estimated_delivery_days",
        "delivery_status", "delivery_delay_days",
        # Items summary
        "total_items", "distinct_products", "distinct_sellers",
        "primary_product_id", "primary_seller_id",
        "primary_category", "primary_seller_state", "primary_seller_city",
        # Revenue
        "total_product_value", "total_freight_value", "total_order_value",
        "revenue", "is_high_value",
        # Payments
        "total_payment_value", "max_installments",
        "primary_payment_type", "payment_method_count", "voucher_value",
        # Pipeline
        "_merged_at", "_batch_id", "_is_active"
    )

# MERGE into Gold
fact_sales_path = f"{GOLD_BASE}fact_sales/"
if not DeltaTable.isDeltaTable(spark, fact_sales_path):
    fact_sales.limit(0).write.format("delta") \
        .partitionBy("order_year_month") \
        .save(fact_sales_path)
    spark.sql(f"CREATE TABLE IF NOT EXISTS gold_db.fact_sales USING DELTA LOCATION '{fact_sales_path}'")

gold_fact_sales = DeltaTable.forPath(spark, fact_sales_path)
gold_fact_sales.alias("t").merge(
    fact_sales.alias("s"), "t.order_id = s.order_id"
).whenMatchedUpdate(set={
    "order_status":        "s.order_status",
    "delivery_status":     "s.delivery_status",
    "actual_delivery_days": "s.actual_delivery_days",
    "delivery_delay_days": "s.delivery_delay_days",
    "revenue":             "s.revenue",
    "_merged_at":          "current_timestamp()",
    "_batch_id":           f"'{BATCH_ID}'"
}).whenNotMatchedInsertAll().execute()

logger.info(f"fact_sales MERGE done in {round(time.time()-start,2)}s")


# ============================================================
# GOLD TABLE 2: fact_reviews
# Grain: one row per review_id
# Combines: reviews + orders (for context) + products (category)
# Business value: Satisfaction KPIs, NPS proxy, response analysis
# ============================================================

logger.info("Building: fact_reviews")
start = time.time()

# Join reviews → orders → items (for product/category context)
# Use Silver orders (full, not just batch) for context enrichment
orders_all = spark.read.format("delta").load(f"{SILVER_BASE}orders/") \
    .select("order_id", "customer_id", "order_status", "order_purchase_timestamp",
            "order_year_month", "actual_delivery_days", "delivery_status")

fact_reviews = reviews \
    .join(orders_all, on="order_id", how="left") \
    .join(
        items.groupBy("order_id").agg(
            first("product_id").alias("product_id"),
            spark_sum("price").alias("order_item_total")
        ),
        on="order_id", how="left"
    ) \
    .join(
        products.select("product_id", "category_english"),
        on="product_id", how="left"
    ) \
    \
    .withColumn("days_to_review",
        when(col("order_purchase_timestamp").isNotNull(),
             (col("review_creation_date").cast("long") -
              col("order_purchase_timestamp").cast("long")) / 86400)
        .otherwise(lit(None))) \
    \
    .withColumn("review_vs_delivery",
        when(col("delivery_status") == "late",   lit("late_delivery"))
        .when(col("delivery_status") == "on_time", lit("on_time_delivery"))
        .otherwise(lit("not_delivered"))) \
    \
    .withColumn("_merged_at",  current_timestamp()) \
    .withColumn("_batch_id",   lit(BATCH_ID)) \
    .withColumn("_is_active",  lit(True)) \
    \
    .select(
        # Keys
        "review_id", "order_id", "customer_id",
        # Review content
        "review_score", "sentiment_bucket",
        "has_comment", "comment_length",
        "review_comment_title", "review_comment_message",
        # Timing
        "review_creation_date", "review_answer_timestamp",
        "response_time_hours", "days_to_review", "review_year_month",
        # Order context
        "order_status", "order_purchase_timestamp",
        "actual_delivery_days", "delivery_status", "review_vs_delivery",
        # Product context
        "product_id", "category_english", "order_item_total",
        # Pipeline
        "_merged_at", "_batch_id", "_is_active"
    )

fact_reviews_path = f"{GOLD_BASE}fact_reviews/"
if not DeltaTable.isDeltaTable(spark, fact_reviews_path):
    fact_reviews.limit(0).write.format("delta") \
        .partitionBy("review_year_month") \
        .save(fact_reviews_path)
    spark.sql(f"CREATE TABLE IF NOT EXISTS gold_db.fact_reviews USING DELTA LOCATION '{fact_reviews_path}'")

gold_fact_reviews = DeltaTable.forPath(spark, fact_reviews_path)
gold_fact_reviews.alias("t").merge(
    fact_reviews.alias("s"), "t.review_id = s.review_id"
).whenMatchedUpdate(set={
    "review_score":         "s.review_score",
    "sentiment_bucket":     "s.sentiment_bucket",
    "response_time_hours":  "s.response_time_hours",
    "_merged_at":           "current_timestamp()",
    "_batch_id":            f"'{BATCH_ID}'"
}).whenNotMatchedInsertAll().execute()

logger.info(f"fact_reviews MERGE done in {round(time.time()-start,2)}s")

# Log both runs
for table in ["fact_sales", "fact_reviews"]:
    spark.sql(f"""
        INSERT INTO pipeline_control.pipeline_run_log
        (batch_id, notebook, layer, status, completed_at)
        VALUES ('{BATCH_ID}', '03_gold', 'gold', 'SUCCESS', current_timestamp())
    """)

dbutils.notebook.exit("SUCCESS")
