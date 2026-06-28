from pyspark.sql import SparkSession
from delta.tables import *

import transformation as tx 

# Initialize Spark
spark = SparkSession.builder.appName("SilverStreamingJob").getOrCreate()
# Enable automatic schema evolution for the entire Spark session
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
spark.conf.set("spark.sql.caseSensitive", "false")


# 1. Update Config to use schema naming
# Format: [LakehouseName].[SchemaName].[TableName]
BRONZE_PAYMENTS = "PayPulseLakehouse.bronze.payment_raw"
BRONZE_ERRORS = "PayPulseLakehouse.bronze.payment_error_raw"

SILVER_PAYMENTS = "PayPulseLakehouse.silver.payment_events"
SILVER_ERRORS = "PayPulseLakehouse.silver.payment_errors"

CHECKPOINT_PATH = "Files/checkpoints/silver_streaming_v6"

def upsert_payments(batch_df, batch_id):
    silver_df = tx.transform_payments(batch_df).dropDuplicates(["EventID"])
    
    # 2. Check existence using full schema path
    if not spark.catalog.tableExists(SILVER_PAYMENTS):
        silver_df.write.format("delta").partitionBy("EventDate").saveAsTable(SILVER_PAYMENTS)
    else:
        # 3. Reference the specific silver schema for the merge
        DeltaTable.forName(spark, SILVER_PAYMENTS).alias("t") \
            .merge(silver_df.alias("s"), "t.EventID = s.EventID") \
            .whenMatchedUpdateAll() \
            .whenNotMatchedInsertAll() \
            .execute()

def upsert_errors(batch_df, batch_id):
    # 4. Direct write to the silver errors table
    tx.transform_errors(batch_df).write.format("delta").mode("append").saveAsTable(SILVER_ERRORS)

# Start Streams
q1 = spark.readStream.table(BRONZE_PAYMENTS).writeStream.foreachBatch(upsert_payments) \
    .option("checkpointLocation", f"{CHECKPOINT_PATH}/payments").trigger(processingTime='1 minute').start()

q2 = spark.readStream.table(BRONZE_ERRORS).writeStream.foreachBatch(upsert_errors) \
    .option("checkpointLocation", f"{CHECKPOINT_PATH}/errors").trigger(processingTime='1 minute').start()

spark.streams.awaitAnyTermination()
