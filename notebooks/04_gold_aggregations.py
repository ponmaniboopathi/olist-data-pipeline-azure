# ============================================================
# NOTEBOOK 04: Gold Aggregations — BI-Ready Summary Tables
# Refreshed fully each run (small aggregated tables)
# Tables: agg_monthly_revenue, agg_category_performance,
#         agg_review_satisfaction, agg_seller_scorecard
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, current_timestamp, when, round as spark_round,
    sum as spark_sum, avg as spark_avg, count, countDistinct,
    max as spark_max, min as spark_min, stddev,
    percentile_approx, first
)
import logging, time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("gold_aggregations")

spark = SparkSession.builder.appName("OlistGoldAgg").getOrCreate()

dbutils.widgets.text("gold_base", "abfss://gold@<storage>.dfs.core.windows.net/olist/")
GOLD_BASE = dbutils.widgets.get("gold_base")

# Read Gold facts (full history for aggregations)
fact_sales   = spark.read.format("delta").load(f"{GOLD_BASE}fact_sales/")   .filter(col("_is_active") == True)
fact_reviews = spark.read.format("delta").load(f"{GOLD_BASE}fact_reviews/") .filter(col("_is_active") == True)


# ============================================================
# AGG TABLE 1: agg_monthly_revenue
# Business: Revenue trend, MoM growth, delivery KPIs by month
# ============================================================

logger.info("Building: agg_monthly_revenue")

monthly_revenue = fact_sales \
    .filter(col("order_status").isin("delivered", "shipped", "invoiced")) \
    .groupBy("order_year_month") \
    .agg(
        count("order_id")                               .alias("total_orders"),
        countDistinct("customer_id")                    .alias("unique_customers"),
        spark_sum("revenue")                            .alias("total_revenue"),
        spark_avg("revenue")                            .alias("avg_order_value"),
        percentile_approx("revenue", 0.5)               .alias("median_order_value"),
        spark_sum("total_freight_value")                .alias("total_freight_revenue"),
        spark_avg("total_items")                        .alias("avg_items_per_order"),
        count(when(col("is_high_value"), True))         .alias("high_value_orders"),
        count(when(col("delivery_status") == "on_time", True)).alias("on_time_deliveries"),
        count(when(col("delivery_status") == "late", True))   .alias("late_deliveries"),
        spark_avg("actual_delivery_days")               .alias("avg_delivery_days"),
        spark_avg("delivery_delay_days")                .alias("avg_delay_days"),
        count(when(col("primary_payment_type") == "credit_card", True)).alias("credit_card_orders"),
        count(when(col("primary_payment_type") == "boleto", True))     .alias("boleto_orders"),
        spark_avg("max_installments")                   .alias("avg_installments")
    ) \
    .withColumn("on_time_rate",
        spark_round(col("on_time_deliveries") / (col("on_time_deliveries") + col("late_deliveries")) * 100, 2)) \
    .withColumn("freight_to_revenue_pct",
        spark_round(col("total_freight_revenue") / col("total_revenue") * 100, 2)) \
    .withColumn("_refreshed_at", current_timestamp()) \
    .orderBy("order_year_month")

monthly_revenue.write.format("delta").mode("overwrite") \
    .save(f"{GOLD_BASE}agg_monthly_revenue/")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS gold_db.agg_monthly_revenue
    USING DELTA LOCATION '{GOLD_BASE}agg_monthly_revenue/'
""")
logger.info(f"agg_monthly_revenue: {monthly_revenue.count()} months")


# ============================================================
# AGG TABLE 2: agg_category_performance
# Business: Which categories drive revenue, have best reviews, best delivery
# ============================================================

logger.info("Building: agg_category_performance")

# Join sales with review scores
sales_with_reviews = fact_sales.join(
    fact_reviews.select("order_id", "review_score", "sentiment_bucket"),
    on="order_id", how="left"
)

category_perf = sales_with_reviews \
    .filter(col("order_status").isin("delivered", "shipped") & col("primary_category").isNotNull()) \
    .groupBy("primary_category") \
    .agg(
        count("order_id")                               .alias("total_orders"),
        spark_sum("revenue")                            .alias("total_revenue"),
        spark_avg("revenue")                            .alias("avg_order_value"),
        spark_avg("review_score")                       .alias("avg_review_score"),
        count(when(col("review_score").isNotNull(), True)).alias("reviewed_orders"),
        count(when(col("sentiment_bucket") == "positive", True)).alias("positive_reviews"),
        count(when(col("sentiment_bucket") == "negative", True)).alias("negative_reviews"),
        spark_avg("actual_delivery_days")               .alias("avg_delivery_days"),
        count(when(col("delivery_status") == "late", True)).alias("late_deliveries"),
        spark_avg("total_freight_value")                .alias("avg_freight_value"),
        spark_avg("total_items")                        .alias("avg_items_per_order")
    ) \
    .withColumn("review_coverage_pct",
        spark_round(col("reviewed_orders") / col("total_orders") * 100, 2)) \
    .withColumn("positive_review_rate",
        spark_round(col("positive_reviews") / col("reviewed_orders") * 100, 2)) \
    .withColumn("revenue_share_pct",
        spark_round(col("total_revenue") /
            fact_sales.filter(col("order_status").isin("delivered", "shipped"))
                      .agg(spark_sum("revenue")).collect()[0][0] * 100, 2)) \
    .withColumn("_refreshed_at", current_timestamp()) \
    .orderBy(col("total_revenue").desc())

category_perf.write.format("delta").mode("overwrite") \
    .save(f"{GOLD_BASE}agg_category_performance/")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS gold_db.agg_category_performance
    USING DELTA LOCATION '{GOLD_BASE}agg_category_performance/'
""")
logger.info(f"agg_category_performance: {category_perf.count()} categories")


# ============================================================
# AGG TABLE 3: agg_review_satisfaction
# Business: NPS proxy, score distribution, delivery impact on reviews
# ============================================================

logger.info("Building: agg_review_satisfaction")

review_satisfaction = fact_reviews \
    .groupBy("review_year_month") \
    .agg(
        count("review_id")                              .alias("total_reviews"),
        spark_avg("review_score")                       .alias("avg_review_score"),
        stddev("review_score")                          .alias("review_score_stddev"),
        count(when(col("review_score") == 5, True))     .alias("score_5_count"),
        count(when(col("review_score") == 4, True))     .alias("score_4_count"),
        count(when(col("review_score") == 3, True))     .alias("score_3_count"),
        count(when(col("review_score") == 2, True))     .alias("score_2_count"),
        count(when(col("review_score") == 1, True))     .alias("score_1_count"),
        count(when(col("sentiment_bucket") == "positive", True)).alias("positive_count"),
        count(when(col("sentiment_bucket") == "neutral",  True)).alias("neutral_count"),
        count(when(col("sentiment_bucket") == "negative", True)).alias("negative_count"),
        count(when(col("has_comment"), True))           .alias("reviews_with_comment"),
        spark_avg("response_time_hours")                .alias("avg_response_time_hours"),
        spark_avg("days_to_review")                     .alias("avg_days_to_review"),
        # Delivery impact: avg score when late vs on_time
        spark_avg(when(col("review_vs_delivery") == "late_delivery",
                       col("review_score")))            .alias("avg_score_late_delivery"),
        spark_avg(when(col("review_vs_delivery") == "on_time_delivery",
                       col("review_score")))            .alias("avg_score_on_time_delivery"),
        count(when(col("review_vs_delivery") == "late_delivery", True)).alias("reviews_after_late"),
        count(when(col("review_vs_delivery") == "on_time_delivery", True)).alias("reviews_after_on_time")
    ) \
    .withColumn("comment_rate",
        spark_round(col("reviews_with_comment") / col("total_reviews") * 100, 2)) \
    .withColumn("satisfaction_rate",
        spark_round(col("positive_count") / col("total_reviews") * 100, 2)) \
    .withColumn("dissatisfaction_rate",
        spark_round(col("negative_count") / col("total_reviews") * 100, 2)) \
    .withColumn("_refreshed_at", current_timestamp()) \
    .orderBy("review_year_month")

review_satisfaction.write.format("delta").mode("overwrite") \
    .save(f"{GOLD_BASE}agg_review_satisfaction/")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS gold_db.agg_review_satisfaction
    USING DELTA LOCATION '{GOLD_BASE}agg_review_satisfaction/'
""")
logger.info(f"agg_review_satisfaction: {review_satisfaction.count()} months")


# ============================================================
# AGG TABLE 4: agg_seller_scorecard
# Business: Seller performance — revenue, satisfaction, delivery
# ============================================================

logger.info("Building: agg_seller_scorecard")

seller_scorecard = fact_sales \
    .filter(col("order_status").isin("delivered", "shipped")) \
    .join(
        fact_reviews.select("order_id", "review_score", "sentiment_bucket"),
        on="order_id", how="left"
    ) \
    .groupBy("primary_seller_id", "primary_seller_state") \
    .agg(
        count("order_id")                               .alias("total_orders"),
        spark_sum("revenue")                            .alias("total_revenue"),
        spark_avg("revenue")                            .alias("avg_order_value"),
        spark_avg("review_score")                       .alias("avg_review_score"),
        count(when(col("review_score").isNotNull(), True)).alias("reviewed_orders"),
        count(when(col("delivery_status") == "on_time", True)).alias("on_time_orders"),
        count(when(col("delivery_status") == "late", True)).alias("late_orders"),
        spark_avg("actual_delivery_days")               .alias("avg_delivery_days"),
        count(when(col("sentiment_bucket") == "positive", True)).alias("positive_reviews"),
        count(when(col("sentiment_bucket") == "negative", True)).alias("negative_reviews")
    ) \
    .withColumn("on_time_rate",
        spark_round(col("on_time_orders") / (col("on_time_orders") + col("late_orders")) * 100, 2)) \
    .withColumn("positive_review_rate",
        spark_round(col("positive_reviews") / col("reviewed_orders") * 100, 2)) \
    .withColumn("seller_tier",
        when((col("total_revenue") > 10000) & (col("avg_review_score") >= 4), lit("premium"))
        .when((col("total_revenue") > 5000)  & (col("avg_review_score") >= 3.5), lit("standard"))
        .otherwise(lit("basic"))) \
    .withColumn("_refreshed_at", current_timestamp()) \
    .orderBy(col("total_revenue").desc())

seller_scorecard.write.format("delta").mode("overwrite") \
    .save(f"{GOLD_BASE}agg_seller_scorecard/")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS gold_db.agg_seller_scorecard
    USING DELTA LOCATION '{GOLD_BASE}agg_seller_scorecard/'
""")
logger.info(f"agg_seller_scorecard: {seller_scorecard.count()} sellers")
dbutils.notebook.exit("SUCCESS — all 4 Gold agg tables refreshed")
