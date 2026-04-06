# ============================================================
# NOTEBOOK 01: Bronze Ingestion — All Olist Sources
# Writes raw Delta tables partitioned by ingestion date
# Sources: CSV files (simulating ADLS landing zone / source drop)
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit, input_file_name
import time
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("bronze_ingestion")

spark = SparkSession.builder.appName("OlistBronzeIngestion").getOrCreate()

# ----------------------------------------------------------
# CONFIG — ADF passes these as widget parameters
# ----------------------------------------------------------
dbutils.widgets.text("batch_id",       "")
dbutils.widgets.text("source_base",    "abfss://landing@<storage>.dfs.core.windows.net/olist/")
dbutils.widgets.text("bronze_base",    "abfss://bronze@<storage>.dfs.core.windows.net/olist/")
dbutils.widgets.text("load_mode",      "incremental")   # incremental | full (full only for bootstrap)

BATCH_ID    = dbutils.widgets.get("batch_id")
SOURCE_BASE = dbutils.widgets.get("source_base")
BRONZE_BASE = dbutils.widgets.get("bronze_base")
LOAD_MODE   = dbutils.widgets.get("load_mode")

# ----------------------------------------------------------
# SOURCE REGISTRY
# Maps logical name → file path + primary key + watermark col
# ----------------------------------------------------------
SOURCES = {
    "olist_orders": {
        "path":         f"{SOURCE_BASE}olist_orders_dataset.csv",
        "primary_key":  "order_id",
        "watermark_col": "order_purchase_timestamp",
        "bronze_path":  f"{BRONZE_BASE}orders/"
    },
    "olist_order_items": {
        "path":         f"{SOURCE_BASE}olist_order_items_dataset.csv",
        "primary_key":  "order_id",           # composite with order_item_id
        "watermark_col": "shipping_limit_date",
        "bronze_path":  f"{BRONZE_BASE}order_items/"
    },
    "olist_payments": {
        "path":         f"{SOURCE_BASE}olist_order_payments_dataset.csv",
        "primary_key":  "order_id",
        "watermark_col": None,                 # no timestamp → full load small table
        "bronze_path":  f"{BRONZE_BASE}payments/"
    },
    "olist_reviews": {
        "path":         f"{SOURCE_BASE}olist_order_reviews_dataset.csv",
        "primary_key":  "review_id",
        "watermark_col": "review_creation_date",
        "bronze_path":  f"{BRONZE_BASE}reviews/"
    },
    "olist_products": {
        "path":         f"{SOURCE_BASE}olist_products_dataset.csv",
        "primary_key":  "product_id",
        "watermark_col": None,                 # reference/dimension — full load
        "bronze_path":  f"{BRONZE_BASE}products/"
    },
    "olist_sellers": {
        "path":         f"{SOURCE_BASE}olist_sellers_dataset.csv",
        "primary_key":  "seller_id",
        "watermark_col": None,                 # reference/dimension — full load
        "bronze_path":  f"{BRONZE_BASE}sellers/"
    },
    "olist_category_translation": {
        "path":         f"{SOURCE_BASE}product_category_name_translation.csv",
        "primary_key":  "product_category_name",
        "watermark_col": None,
        "bronze_path":  f"{BRONZE_BASE}category_translation/"
    }
}

# ----------------------------------------------------------
# HELPER: Get last watermark
# ----------------------------------------------------------
def get_last_watermark(source_name: str) -> str:
    try:
        wm_df = spark.sql(f"""
            SELECT MAX(last_loaded_at) AS last_wm
            FROM pipeline_control.watermark_log
            WHERE source_name = '{source_name}' AND status = 'SUCCESS'
        """)
        wm = wm_df.collect()[0]["last_wm"]
        return str(wm) if wm else "1900-01-01 00:00:00"
    except Exception:
        return "1900-01-01 00:00:00"

# ----------------------------------------------------------
# HELPER: Update watermark
# ----------------------------------------------------------
def update_watermark(source_name: str, new_wm, count: int):
    spark.sql(f"""
        INSERT INTO pipeline_control.watermark_log
        (source_name, last_loaded_at, record_count, batch_id, status)
        VALUES ('{source_name}', '{new_wm}', {count}, '{BATCH_ID}', 'SUCCESS')
    """)

# ----------------------------------------------------------
# INGEST EACH SOURCE
# ----------------------------------------------------------
results = {}

for source_name, cfg in SOURCES.items():
    start_time = time.time()
    logger.info(f"Starting ingestion: {source_name}")

    try:
        # Read source CSV with inferred schema
        df = spark.read \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .option("encoding", "UTF-8") \
            .csv(cfg["path"])

        raw_count = df.count()

        # Apply watermark filter for incremental sources
        wm_col = cfg["watermark_col"]
        if LOAD_MODE == "incremental" and wm_col:
            from pyspark.sql.functions import to_timestamp, col
            last_wm = get_last_watermark(source_name)
            df = df.filter(
                to_timestamp(col(wm_col)) > to_timestamp(lit(last_wm))
            )
            incremental_count = df.count()
            logger.info(f"{source_name}: {raw_count} total → {incremental_count} incremental (wm={last_wm})")
        else:
            incremental_count = raw_count
            logger.info(f"{source_name}: {raw_count} records (full load)")

        if incremental_count == 0:
            logger.info(f"{source_name}: No new records. Skipping.")
            results[source_name] = "SKIPPED"
            continue

        # Add pipeline metadata
        df = df \
            .withColumn("_ingested_at", current_timestamp()) \
            .withColumn("_batch_id", lit(BATCH_ID)) \
            .withColumn("_source_file", input_file_name()) \
            .withColumn("_source_name", lit(source_name))

        # Write to Bronze (Delta, append, partitioned by ingestion date)
        df.write \
            .format("delta") \
            .mode("append") \
            .partitionBy("_ingested_at") \
            .option("mergeSchema", "true") \
            .save(cfg["bronze_path"])

        # Update watermark for timestamp-based sources
        if wm_col:
            from pyspark.sql.functions import max as spark_max, to_timestamp, col
            new_wm = df.agg(spark_max(to_timestamp(col(wm_col)))).collect()[0][0]
            update_watermark(source_name, new_wm, incremental_count)

        elapsed = round(time.time() - start_time, 2)
        logger.info(f"{source_name}: Bronze write complete in {elapsed}s")

        # Log to pipeline_run_log
        spark.sql(f"""
            INSERT INTO pipeline_control.pipeline_run_log
            (batch_id, notebook, layer, status, record_count, duration_secs)
            VALUES ('{BATCH_ID}', '01_bronze_ingestion', 'bronze', 'SUCCESS',
                    {incremental_count}, {elapsed})
        """)

        results[source_name] = f"SUCCESS|{incremental_count}"

    except Exception as e:
        logger.error(f"{source_name}: FAILED — {e}")
        spark.sql(f"""
            INSERT INTO pipeline_control.pipeline_run_log
            (batch_id, notebook, layer, status, error_message)
            VALUES ('{BATCH_ID}', '01_bronze_ingestion', 'bronze', 'FAILED', '{str(e)[:500]}')
        """)
        results[source_name] = f"FAILED|{e}"

logger.info(f"Bronze ingestion complete. Results: {results}")
dbutils.notebook.exit(str(results))
