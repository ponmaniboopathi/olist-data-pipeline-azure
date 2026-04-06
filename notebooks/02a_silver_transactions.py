# ============================================================
# NOTEBOOK 02a: Silver — Orders + Items + Payments
# Cleans, validates, and enriches transactional tables
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, when, lit, trim, lower, upper,
    current_timestamp, datediff, round as spark_round,
    coalesce, sum as spark_sum, count, max as spark_max
)
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType, IntegerType
import logging, time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("silver_transactions")

spark = SparkSession.builder.appName("OlistSilverTransactions").getOrCreate()

# ----------------------------------------------------------
# CONFIG
# ----------------------------------------------------------
dbutils.widgets.text("batch_id",     "")
dbutils.widgets.text("bronze_base",  "abfss://bronze@<storage>.dfs.core.windows.net/olist/")
dbutils.widgets.text("silver_base",  "abfss://silver@<storage>.dfs.core.windows.net/olist/")

BATCH_ID    = dbutils.widgets.get("batch_id")
BRONZE_BASE = dbutils.widgets.get("bronze_base")
SILVER_BASE = dbutils.widgets.get("silver_base")

# ============================================================
# SECTION A: ORDERS
# Known issues from profiling:
#   - order_approved_at:          160 nulls  (orders not yet approved)
#   - order_delivered_carrier_date: 1783 nulls (not yet shipped)
#   - order_delivered_customer_date: 2965 nulls (not yet delivered)
#   - All timestamp cols are strings → cast needed
#   - order_id: 0 duplicates ✓
# ============================================================

logger.info("Processing: orders")
start = time.time()

orders_raw = spark.read.format("delta") \
    .load(f"{BRONZE_BASE}orders/") \
    .filter(col("_batch_id") == BATCH_ID)

raw_orders_count = orders_raw.count()

# DQ Rule 1: order_id must never be null (hard fail)
null_order_ids = orders_raw.filter(col("order_id").isNull()).count()
if null_order_ids > 0:
    raise ValueError(f"CRITICAL: {null_order_ids} orders with null order_id. Aborting.")

# DQ Rule 2: order_purchase_timestamp must never be null
null_ts = orders_raw.filter(col("order_purchase_timestamp").isNull()).count()
if null_ts > 0:
    raise ValueError(f"CRITICAL: {null_ts} orders with null purchase timestamp. Aborting.")

# Dedup (no dupes in source, but defensive)
window_orders = Window.partitionBy("order_id").orderBy(col("order_purchase_timestamp").desc())
from pyspark.sql.functions import row_number
orders_deduped = orders_raw \
    .withColumn("_rn", row_number().over(window_orders)) \
    .filter(col("_rn") == 1).drop("_rn")

dup_orders = raw_orders_count - orders_deduped.count()

# Transformations
orders_silver = orders_deduped \
    .withColumn("order_status",                    lower(trim(col("order_status")))) \
    .withColumn("order_purchase_timestamp",        to_timestamp(col("order_purchase_timestamp"))) \
    .withColumn("order_approved_at",               to_timestamp(col("order_approved_at"))) \
    .withColumn("order_delivered_carrier_date",    to_timestamp(col("order_delivered_carrier_date"))) \
    .withColumn("order_delivered_customer_date",   to_timestamp(col("order_delivered_customer_date"))) \
    .withColumn("order_estimated_delivery_date",   to_timestamp(col("order_estimated_delivery_date"))) \
    \
    .withColumn("approval_delay_mins",
        when(col("order_approved_at").isNotNull(),
             (col("order_approved_at").cast("long") - col("order_purchase_timestamp").cast("long")) / 60
        ).otherwise(lit(None))) \
    \
    .withColumn("actual_delivery_days",
        when(col("order_delivered_customer_date").isNotNull(),
             datediff(col("order_delivered_customer_date"), col("order_purchase_timestamp"))
        ).otherwise(lit(None))) \
    \
    .withColumn("estimated_delivery_days",
        datediff(col("order_estimated_delivery_date"), col("order_purchase_timestamp"))) \
    \
    .withColumn("delivery_status",
        when(col("order_status") == "delivered",
             when(col("order_delivered_customer_date") <= col("order_estimated_delivery_date"),
                  lit("on_time"))
             .otherwise(lit("late")))
        .when(col("order_status") == "canceled", lit("canceled"))
        .otherwise(lit("in_progress"))) \
    \
    .withColumn("order_year_month",
        col("order_purchase_timestamp").cast("string").substr(1, 7)) \
    \
    .withColumn("_transformed_at", current_timestamp()) \
    .withColumn("_batch_id", lit(BATCH_ID)) \
    .select(
        "order_id", "customer_id", "order_status",
        "order_purchase_timestamp", "order_approved_at",
        "order_delivered_carrier_date", "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "approval_delay_mins", "actual_delivery_days",
        "estimated_delivery_days", "delivery_status",
        "order_year_month", "_transformed_at", "_batch_id"
    )

orders_silver.write.format("delta").mode("append") \
    .partitionBy("order_year_month") \
    .option("mergeSchema", "true") \
    .save(f"{SILVER_BASE}orders/")

# Log DQ
spark.sql(f"""
    INSERT INTO pipeline_control.dq_log
    (batch_id, layer, source_name, raw_count, null_key_count, duplicate_count, clean_count, dq_rules_failed)
    VALUES ('{BATCH_ID}', 'silver', 'orders', {raw_orders_count}, 0, {dup_orders}, {orders_silver.count()}, '')
""")
logger.info(f"Orders silver done in {round(time.time()-start,2)}s")


# ============================================================
# SECTION B: ORDER ITEMS
# Known issues from profiling:
#   - No nulls, no duplicates ✓
#   - Price range: 0.85 - 6735 (check for 0 or negative)
#   - freight_value: 0.0 exists (valid — some free shipping promos)
# ============================================================

logger.info("Processing: order_items")
start = time.time()

items_raw = spark.read.format("delta") \
    .load(f"{BRONZE_BASE}order_items/") \
    .filter(col("_batch_id") == BATCH_ID)

raw_items_count = items_raw.count()

# DQ: order_id and product_id must not be null
null_item_keys = items_raw.filter(col("order_id").isNull() | col("product_id").isNull()).count()
if null_item_keys > 0:
    raise ValueError(f"CRITICAL: {null_item_keys} order_items with null keys.")

# DQ: price must be > 0
invalid_price = items_raw.filter(col("price") <= 0).count()

# Dedup on composite key (order_id + order_item_id)
window_items = Window.partitionBy("order_id", "order_item_id").orderBy(col("shipping_limit_date").desc())
items_deduped = items_raw \
    .withColumn("_rn", row_number().over(window_items)) \
    .filter(col("_rn") == 1).drop("_rn")

items_silver = items_deduped \
    .filter(col("price") > 0) \
    .withColumn("price",              col("price").cast(DoubleType())) \
    .withColumn("freight_value",      col("freight_value").cast(DoubleType())) \
    .withColumn("shipping_limit_date", to_timestamp(col("shipping_limit_date"))) \
    .withColumn("total_item_value",   spark_round(col("price") + col("freight_value"), 2)) \
    .withColumn("freight_pct",
        spark_round(col("freight_value") / col("price") * 100, 2)) \
    .withColumn("_transformed_at", current_timestamp()) \
    .withColumn("_batch_id", lit(BATCH_ID)) \
    .select(
        "order_id", "order_item_id", "product_id", "seller_id",
        "shipping_limit_date", "price", "freight_value",
        "total_item_value", "freight_pct",
        "_transformed_at", "_batch_id"
    )

items_silver.write.format("delta").mode("append") \
    .partitionBy("_batch_id") \
    .option("mergeSchema", "true") \
    .save(f"{SILVER_BASE}order_items/")

spark.sql(f"""
    INSERT INTO pipeline_control.dq_log
    (batch_id, layer, source_name, raw_count, null_key_count, duplicate_count, clean_count, dq_rules_failed)
    VALUES ('{BATCH_ID}', 'silver', 'order_items', {raw_items_count}, {null_item_keys},
            {raw_items_count - items_deduped.count()}, {items_silver.count()},
            '{"price_lte_zero" if invalid_price > 0 else ""}')
""")
logger.info(f"Items silver done in {round(time.time()-start,2)}s")


# ============================================================
# SECTION C: PAYMENTS
# Known issues from profiling:
#   - No nulls, no duplicates ✓
#   - payment_type 'not_defined': 3 rows → flag but keep
#   - One order can have multiple payment rows (installments/split)
# ============================================================

logger.info("Processing: payments")
start = time.time()

payments_raw = spark.read.format("delta") \
    .load(f"{BRONZE_BASE}payments/") \
    .filter(col("_batch_id") == BATCH_ID)

raw_pay_count = payments_raw.count()

# DQ: order_id must not be null
null_pay_keys = payments_raw.filter(col("order_id").isNull()).count()
if null_pay_keys > 0:
    raise ValueError(f"CRITICAL: {null_pay_keys} payments with null order_id.")

# Flag 'not_defined' payment type — keep but mark
payments_silver = payments_raw \
    .withColumn("payment_type",         lower(trim(col("payment_type")))) \
    .withColumn("payment_value",        col("payment_value").cast(DoubleType())) \
    .withColumn("payment_installments", col("payment_installments").cast(IntegerType())) \
    .withColumn("is_valid_payment_type",
        when(col("payment_type") == "not_defined", lit(False))
        .otherwise(lit(True))) \
    .withColumn("_transformed_at", current_timestamp()) \
    .withColumn("_batch_id", lit(BATCH_ID)) \
    .select(
        "order_id", "payment_sequential", "payment_type",
        "payment_installments", "payment_value",
        "is_valid_payment_type", "_transformed_at", "_batch_id"
    )

payments_silver.write.format("delta").mode("append") \
    .partitionBy("payment_type") \
    .option("mergeSchema", "true") \
    .save(f"{SILVER_BASE}payments/")

spark.sql(f"""
    INSERT INTO pipeline_control.dq_log
    (batch_id, layer, source_name, raw_count, null_key_count, duplicate_count, clean_count, dq_rules_failed)
    VALUES ('{BATCH_ID}', 'silver', 'payments', {raw_pay_count}, {null_pay_keys}, 0, {payments_silver.count()}, '')
""")
logger.info(f"Payments silver done in {round(time.time()-start,2)}s")

dbutils.notebook.exit("SUCCESS")
