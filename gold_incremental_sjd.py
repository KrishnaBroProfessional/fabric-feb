from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable

# 1. Initialize Session
spark = SparkSession.builder.appName("Gold_Incremental_Orchestrator").getOrCreate()

spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
spark.conf.set("spark.sql.caseSensitive", "false")
spark.conf.set("spark.sql.parquet.vorder.enabled", "true")
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")



# 2. Configuration
LAKEHOUSE = "PayPulseLakehouse"
CHECKPOINT_BASE = "Files/checkpoints/gold_layer"
SILVER_PAYMENTS = f"{LAKEHOUSE}.silver.payment_events"
SILVER_ERRORS = f"{LAKEHOUSE}.silver.payment_errors"

def upsert_to_gold(df, batch_id, table_name, join_keys):
    """Generic incremental upsert using Delta Merge"""
    target_path = f"{LAKEHOUSE}.gold.{table_name}"
    
    if not spark.catalog.tableExists(target_path):
        # Initial load
        df.write.format("delta").mode("overwrite").saveAsTable(target_path)
    else:
        # Incremental Merge
        dt = DeltaTable.forName(spark, target_path)
        dt.alias("t").merge(df.alias("s"), join_keys) \
          .whenMatchedUpdateAll() \
          .whenNotMatchedInsertAll() \
          .execute()

# --- 17 METRIC DEFINITIONS (AGGREGATION LOGIC) ---

def process_batch(batch_df, batch_id):
    # Persist batch_df as it's used for multiple aggregations
    batch_df.cache()
    
    # ---------------------------------------------------------
    # PART 1: PAYMENT METRICS (7 METRICS)
    # ---------------------------------------------------------
    
    # 1. Daily Channel Performance
    m1 = batch_df.groupBy("EventDate", "Channel").agg(
        F.sum("Amount").alias("TPV"), F.count("PaymentID").alias("TxnCount"))
    upsert_to_gold(m1, batch_id, "channel_performance", "t.EventDate = s.EventDate AND t.Channel = s.Channel")

    # 2. Merchant Risk
    m2 = batch_df.filter("MerchantID IS NOT NULL").groupBy("MerchantID").agg(
        F.count("PaymentID").alias("Attempts"),
        F.mean(F.when(F.col("IsSuccess") == False, 1).otherwise(0)).alias("FailureRate"))
    upsert_to_gold(m2, batch_id, "merchant_risk", "t.MerchantID = s.MerchantID")

    # 3. System Load
    m3 = batch_df.groupBy("SourceSystem", "Channel").count()
    upsert_to_gold(m3, batch_id, "system_load", "t.SourceSystem = s.SourceSystem AND t.Channel = s.Channel")

    # 4. Customer Segmentation
    m4 = batch_df.groupBy("CustomerID").agg(F.count("PaymentID").alias("Freq"), F.sum("Amount").alias("Spend"))
    upsert_to_gold(m4, batch_id, "customer_segments", "t.CustomerID = s.CustomerID")

    # 5. Root Cause Analysis
    m5 = batch_df.filter("IsSuccess = False").groupBy("FailureReason").count()
    upsert_to_gold(m5, batch_id, "failure_reasons", "t.FailureReason = s.FailureReason")

    # 6. Geo Growth
    m6 = batch_df.groupBy("GeoState", "GeoCity").agg(F.sum("Amount").alias("Volume"))
    upsert_to_gold(m6, batch_id, "geo_growth", "t.GeoState = s.GeoState AND t.GeoCity = s.GeoCity")

    # 7. High Value Audit
    m7 = batch_df.filter("Amount > 10000")
    m7.write.format("delta").mode("append").saveAsTable(f"{LAKEHOUSE}.gold.high_value_audit")

    # ---------------------------------------------------------
    # PART 2: ERROR METRICS (5 METRICS)
    # ---------------------------------------------------------
    
    batch_df.unpersist()

def process_error_batch(batch_df, batch_id):
    batch_df.cache()
    
    # 8. Error Matrix
    m8 = batch_df.groupBy("SourceSystem", "ErrorCategory", "FailureReason").count()
    upsert_to_gold(m8, batch_id, "error_matrix", "t.SourceSystem = s.SourceSystem AND t.ErrorCategory = s.ErrorCategory AND t.FailureReason = s.FailureReason")

    # 9. Security Audit
    m9 = batch_df.groupBy("IPAddress", "DeviceID").agg(F.count("ErrorID").alias("Vol"))
    upsert_to_gold(m9, batch_id, "security_audit", "t.IPAddress = s.IPAddress AND t.DeviceID = s.DeviceID")

    # 10. Channel Stability
    m10 = batch_df.groupBy("Channel", "StatusCode").count()
    upsert_to_gold(m10, batch_id, "channel_stability", "t.Channel = s.Channel AND t.StatusCode = s.StatusCode")

    # 11. Geo Clusters
    m11 = batch_df.groupBy("GeoState", "GeoCity").count()
    upsert_to_gold(m11, batch_id, "error_geo_clusters", "t.GeoState = s.GeoState AND t.GeoCity = s.GeoCity")

    # 12. Financial Leakage
    m12 = batch_df.groupBy("ErrorCategory").agg(F.sum("Amount").alias("BlockedVolume"))
    upsert_to_gold(m12, batch_id, "financial_leakage", "t.ErrorCategory = s.ErrorCategory")

    batch_df.unpersist()

# ---------------------------------------------------------
# PART 3: COMBINED METRICS (5 METRICS)
# ---------------------------------------------------------
# Note: Combined metrics are handled as a standard batch job at the end of the script 
# as they require full joins between the two Silver tables.

def run_combined_metrics():
    p = spark.read.table(SILVER_PAYMENTS)
    e = spark.read.table(SILVER_ERRORS)

    # 13. Recovery Rate
    m13 = e.alias("e").join(p.alias("p"), (F.col("e.CustomerID") == F.col("p.CustomerID")) & 
          (F.col("p.EventGeneratedTime").between(F.col("e.ErrorTimestamp"), F.col("e.ErrorTimestamp") + F.expr("INTERVAL 30 MINUTES"))), "inner") \
          .agg(F.countDistinct("e.PaymentID").alias("Recovered"))
    m13.write.mode("overwrite").saveAsTable(f"{LAKEHOUSE}.gold.recovery_metrics")

    # 14. Integrity Audit
    m14 = p.join(e, "PaymentID", "inner").select("PaymentID", "IsSuccess", "ErrorCategory")
    m14.write.mode("overwrite").saveAsTable(f"{LAKEHOUSE}.gold.integrity_audit")

    # 15. Abandoned Revenue
    m15 = e.join(p, "PaymentID", "left_anti").agg(F.sum("Amount").alias("TotalLost"))
    m15.write.mode("overwrite").saveAsTable(f"{LAKEHOUSE}.gold.lost_revenue")

    # 16. Technical vs Functional Ratio
    tech = e.select(F.lit("Technical").alias("Type"), "Channel")
    func = p.filter("IsSuccess = false").select(F.lit("Functional").alias("Type"), "Channel")
    m16 = tech.union(func).groupBy("Channel", "Type").count()
    m16.write.mode("overwrite").saveAsTable(f"{LAKEHOUSE}.gold.failure_mix")

    # 17. Frustration Index
    m17 = e.groupBy("CustomerID").count().alias("e").join(p.groupBy("CustomerID").count().alias("p"), "CustomerID") \
          .select("CustomerID", (F.col("e.count")/F.col("p.count")).alias("Score"))
    m17.write.mode("overwrite").saveAsTable(f"{LAKEHOUSE}.gold.frustration_index")

# --- EXECUTION ---

# Trigger incremental payment-based gold tables
spark.readStream.table(SILVER_PAYMENTS).writeStream \
    .foreachBatch(process_batch) \
    .trigger(availableNow=True) \
    .option("checkpointLocation", f"{CHECKPOINT_BASE}/payments") \
    .start().awaitTermination()

# Trigger incremental error-based gold tables
spark.readStream.table(SILVER_ERRORS).writeStream \
    .foreachBatch(process_error_batch) \
    .trigger(availableNow=True) \
    .option("checkpointLocation", f"{CHECKPOINT_BASE}/errors") \
    .start().awaitTermination()

# Run combined metrics as a final batch step
run_combined_metrics()
