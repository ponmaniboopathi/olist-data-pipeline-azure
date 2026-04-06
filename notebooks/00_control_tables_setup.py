# ============================================================
# NOTEBOOK 00: Control Tables Setup
# Run ONCE before pipeline go-live
# ============================================================

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("OlistControlSetup").getOrCreate()

spark.sql("CREATE DATABASE IF NOT EXISTS pipeline_control")
spark.sql("CREATE DATABASE IF NOT EXISTS bronze_db")
spark.sql("CREATE DATABASE IF NOT EXISTS silver_db")
spark.sql("CREATE DATABASE IF NOT EXISTS gold_db")

# Watermark log
spark.sql("""
    CREATE TABLE IF NOT EXISTS pipeline_control.watermark_log (
        source_name    STRING    NOT NULL COMMENT 'Logical source name e.g. olist_orders',
        last_loaded_at TIMESTAMP NOT NULL,
        record_count   BIGINT,
        batch_id       STRING,
        status         STRING,
        created_at     TIMESTAMP DEFAULT current_timestamp()
    ) USING DELTA
""")

# DQ log
spark.sql("""
    CREATE TABLE IF NOT EXISTS pipeline_control.dq_log (
        batch_id        STRING,
        layer           STRING,
        source_name     STRING,
        raw_count       BIGINT,
        null_key_count  BIGINT,
        duplicate_count BIGINT,
        clean_count     BIGINT,
        dq_rules_failed STRING   COMMENT 'Comma-separated failed rule names',
        logged_at       TIMESTAMP DEFAULT current_timestamp()
    ) USING DELTA
""")

# Pipeline run audit
spark.sql("""
    CREATE TABLE IF NOT EXISTS pipeline_control.pipeline_run_log (
        batch_id      STRING,
        notebook      STRING,
        layer         STRING,
        status        STRING,
        error_message STRING,
        record_count  BIGINT,
        duration_secs DOUBLE,
        completed_at  TIMESTAMP DEFAULT current_timestamp()
    ) USING DELTA
""")

print("All control tables created.")
