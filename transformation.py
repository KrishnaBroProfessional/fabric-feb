from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import *

# Shared JSON Schema for Error Payloads
PAYLOAD_SCHEMA = StructType([
    StructField("paymentId", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("amount", DecimalType(18, 2), True),
    StructField("currency", StringType(), True),
    StructField("status", StructType([
        StructField("code", StringType(), True),
        StructField("text", StringType(), True),
        StructField("reason", StringType(), True)
    ])),
    StructField("device", StructType([StructField("id", StringType(), True), StructField("ip", StringType(), True)])),
    StructField("geo", StringType(), True),
    StructField("source", StringType(), True),
    StructField("eventGeneratedTime", StringType(), True)
])



def transform_payments(df):
    """Applies cleaning, type enforcement, and derives LatencyMs for Payments."""
    return df.select(
        F.col("EventID").cast("string"),
        F.col("PaymentID").cast("string"),
        F.to_utc_timestamp("EventGeneratedTime", "UTC").alias("EventGeneratedTime"),
        F.to_utc_timestamp("EventReceivedTime", "UTC").alias("EventReceivedTime"),
        F.to_date("EventGeneratedTime").alias("EventDate"),
        F.upper(F.col("Channel")).alias("Channel"),
        F.upper(F.col("SourceSystem")).alias("SourceSystem"),
        F.col("CustomerID"), 
        F.col("BeneficiaryID"),
        F.col("AmountRaw").cast("decimal(18,2)").alias("Amount"),
        # Fixed with F.expr to resolve "CurrencyRaw" safely
        F.expr("COALESCE(NULLIF(CurrencyRaw, 'NULL'), 'INR')").alias("Currency"),
        F.lpad(F.col("StatusCodeRaw").cast("string"), 2, "0").alias("StatusCode"),
        F.upper(F.col("StatusMessageRaw")).alias("StatusMessage"),
        # Replaced F.nullif with F.expr for stability
        F.expr("NULLIF(UPPER(FailureReasonRaw), 'NULL')").alias("FailureReason"),
        F.expr("NULLIF(MerchantIDRaw, 'NULL')").alias("MerchantID"),
        F.col("MerchantCategoryRaw").cast("int").alias("MCC"),
        F.expr("NULLIF(DeviceIDRaw, 'NULL')").alias("DeviceID"),
        F.expr("NULLIF(IPAddressRaw, 'NULL')").alias("IPAddress"),
        F.split(F.col("GeoLocationRaw"), ",").getItem(0).alias("GeoCity"),
        F.split(F.col("GeoLocationRaw"), ",").getItem(1).alias("GeoState"),
        F.col("AuthModeRaw").alias("AuthMode")
    ).withColumn("IsSuccess", F.col("StatusCode") == "00") \
     .withColumn("StatusCategory", 
        F.when(F.col("StatusCode") == "00", "SUCCESS")
         .when(F.col("StatusCode") == "01", "PROCESSING")
         .when(F.col("StatusCode").isin("09", "91"), "FAILED")
         .otherwise("UNKNOWN")) \
     .withColumn("LatencyMs", 
        (F.unix_timestamp("EventReceivedTime") - F.unix_timestamp("EventGeneratedTime")).cast("long") * 1000)


def transform_errors(df):
    """Parses JSON, standardizes names, and derives LatencyMs for Errors."""
    df_clean = df.withColumn("CleanPayload", F.regexp_replace(F.col("ReceivedPayload"), "\\{\\{", "{"))
    df_clean = df_clean.withColumn("CleanPayload", F.regexp_replace(F.col("CleanPayload"), "\\}\\}", "}"))
    return df_clean.withColumn("p", F.from_json(F.col("CleanPayload"), PAYLOAD_SCHEMA)) \
        .select(
            F.col("ErrorID").cast("string"),
            F.col("EventIDRaw").alias("EventID"),
            F.col("p.paymentId").alias("PaymentID"),
            F.to_utc_timestamp("ErrorTimestamp", "UTC").alias("ErrorTimestamp"),
            F.to_utc_timestamp("p.eventGeneratedTime", "UTC").alias("EventGeneratedTime"),
            F.col("ErrorCategory"), 
            F.col("ErrorDetails"),
            F.upper(F.col("p.channel")).alias("Channel"),
            F.col("p.amount").cast("decimal(18,2)").alias("Amount"),
            F.coalesce(F.col("p.currency"), F.lit("INR")).alias("Currency"),
            F.lpad(F.col("p.status.code"), 2, "0").alias("StatusCode"),
            F.upper(F.col("p.status.text")).alias("StatusCategory"), # Standardized for errors
            F.expr("NULLIF(UPPER(p.status.reason), '')").alias("FailureReason"),
            F.col("p.device.id").alias("DeviceID"),
            F.col("p.device.ip").alias("IPAddress"),
            F.split(F.col("p.geo"), ",").getItem(0).alias("GeoCity"),
            F.split(F.col("p.geo"), ",").getItem(1).alias("GeoState"),
            F.upper(F.col("p.source")).alias("SourceSystem")
        ).withColumn("LatencyMs", 
            (F.unix_timestamp("ErrorTimestamp") - F.unix_timestamp("EventGeneratedTime")).cast("long") * 1000)

