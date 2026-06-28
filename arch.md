Following : 

# Bronze Layer
EventHub (payment_raw) -> ManageFields [ Mask : SenderAccountID,ReceiverAccountID] -> lakehouse+eventhouse

EventHub (payment_error_raw) -> ManageFields[ Normalize ReceivedPayload COLUMN ,  Mask : SenderAccountID,ReceiverAccountID, Rename Text Column as StatusMessageRaw] -> lakehouse+eventhouse


# Silver Layer

Using our schema samples: EventID, EventGeneratedTime, EventReceivedTime, PaymentID, Channel, SourceSystem, CustomerID, BeneficiaryID, AmountRaw, CurrencyRaw, StatusCodeRaw, StatusMessageRaw, FailureReasonRaw, MerchantIDRaw, MerchantCategoryRaw, DeviceIDRaw, IPAddressRaw, GeoLocationRaw, AuthModeRaw, RawPayload, etc.
## Silver tables (Lakehouse Delta):

### silver.payment_events
#### rename column by remove all 'raw' substring from all columns headers name.
Renames: remove “Raw” suffixes (e.g., AmountRaw→Amount, CurrencyRaw→Currency, …).
Type enforcement: timestamps to UTC; Amount → DECIMAL(18,2) (you had high‑precision floats); standardized StatusCode to '00','01','09','91'. 
Domain normalization: StatusMessage (SUCCESS/FAILED/PROCESSING/TIMEOUT) + FailureReason (e.g., INSUFFICIENT_FUNDS/DO_NOT_HONOUR/INVALID_PIN). 
Derived: LatencyMs = EventReceivedTime - EventGeneratedTime, IsSuccess, StatusCategory, GeoCity/GeoState from GeoLocation. 
Keys & dedupe: PK(EventID), idempotent upsert; secondary guard (PaymentID,EventGeneratedTime).
Partitioning: by EventDate. 


### silver.payment_errors

Normalize ReceivedPayload (parse JSON), keep ErrorCategory (SchemaMismatch/DataTypeError/NullField/ParseError), ErrorDetails, ErrorTimestamp, map EventIDRaw→EventID. 

### Views

silver.vw_payment_with_errors: left join events↔errors (latest error per EventID).
silver.vw_ops_kpis_minute: minute‑grain txn_count, approval_rate, fail_rate, latency_p95.


-- Spark SQL: build curated Silver table
CREATE OR REPLACE TABLE silver.payment_events
USING delta
PARTITIONED BY (EventDate)
AS
SELECT
  CAST(EventID AS STRING)                               AS EventID,
  CAST(PaymentID AS STRING)                             AS PaymentID,
  to_utc_timestamp(EventGeneratedTime)                  AS EventGeneratedTime,
  to_utc_timestamp(EventReceivedTime)                   AS EventReceivedTime,
  DATE(EventGeneratedTime)                              AS EventDate,
  HOUR(EventGeneratedTime)                              AS EventHour,
  UPPER(Channel)                                        AS Channel,
  UPPER(SourceSystem)                                   AS SourceSystem,
  CustomerID, BeneficiaryID,
  ROUND(CAST(AmountRaw AS DECIMAL(18,6)), 2)            AS Amount,
  COALESCE(NULLIF(CurrencyRaw,'NULL'),'INR')            AS Currency,
  LPAD(CAST(StatusCodeRaw AS STRING), 2, '0')           AS StatusCode,
  UPPER(StatusMessageRaw)                               AS StatusMessage,
  NULLIF(UPPER(FailureReasonRaw),'NULL')                AS FailureReason,
  NULLIF(MerchantIDRaw,'NULL')                          AS MerchantID,
  CAST(NULLIF(MerchantCategoryRaw,'NULL') AS INT)       AS MCC,
  NULLIF(DeviceIDRaw,'NULL')                            AS DeviceID,
  NULLIF(IPAddressRaw,'NULL')                           AS IPAddress,
  SPLIT(GeoLocationRaw, ',')[0]                         AS GeoCity,
  SPLIT(GeoLocationRaw, ',')[1]                         AS GeoState,
  NULLIF(AuthModeRaw,'NULL')                            AS AuthMode,
  CASE WHEN LPAD(CAST(StatusCodeRaw AS STRING),2,'0')='00' THEN true ELSE false END AS IsSuccess,
  CASE
    WHEN LPAD(CAST(StatusCodeRaw AS STRING),2,'0')='00' THEN 'SUCCESS'
    WHEN LPAD(CAST(StatusCodeRaw AS STRING),2,'0')='01' THEN 'PROCESSING'
    WHEN LPAD(CAST(StatusCodeRaw AS STRING),2,'0') IN ('09','91') THEN 'FAILED'
    ELSE 'UNKNOWN' END                                  AS StatusCategory,
  TIMESTAMPDIFF(MILLISECOND,
    to_utc_timestamp(EventGeneratedTime),
    to_utc_timestamp(EventReceivedTime))                AS LatencyMs
FROM bronze.payment_raw;





let latest_errors =
    payment_error_raw
    | summarize arg_max(todatetime(ErrorTimestamp), *) by EventIDRaw;
payment_raw
| join kind=leftouter (latest_errors) on $left.EventID == $right.EventIDRaw
| project
    EventID, PaymentID, Channel, SourceSystem, AmountRaw, CurrencyRaw,
    StatusCodeRaw, StatusMessageRaw,
    ErrorCategory, ErrorDetails, ErrorTimestamp



CREATE OR REPLACE VIEW silver.vw_payment_with_errors AS
SELECT
  e.*,
  er.ErrorCategory,
  er.ErrorDetails,
  er.ErrorTimestamp
FROM silver.payment_events e
LEFT JOIN (
  SELECT EventID,
         FIRST_VALUE(ErrorCategory)  OVER (PARTITION BY EventID ORDER BY ErrorTimestamp DESC) AS ErrorCategory,
         FIRST_VALUE(ErrorDetails)   OVER (PARTITION BY EventID ORDER BY ErrorTimestamp DESC) AS ErrorDetails,
         MAX(ErrorTimestamp)         OVER (PARTITION BY EventID)                              AS ErrorTimestamp
  FROM silver.payment_errors
) er
ON e.EventID = er.EventID;



# KPIs for real‑time & batch

- Real‑time (Eventhouse/KQL): define 1‑minute hop windows for txn_count, approval_rate, fail_rate, P95 latency by Channel/Source—ideal for live tiles and alerts. Eventhouse is optimized for time‑series windows. 
- Batch (Lakehouse/Warehouse/Gold/PySpark): persist daily aggregates and merchant/channel cohorts following medallion best practices.


# Drive Data Activator rules off KQL (or Real‑Time Dashboard tiles):

Approval rate < 85% for 2 consecutive minutes on UPI
P95 latency > 2s on CARD
Trigger Teams/email or Power Automate flows (ticketing, runbooks).