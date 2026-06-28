

> **Tables (from schemas)**
>
> *   **`payments_raw_eventstream`** – the real‑time events landing table (Event/Payment fields suffixed with `Raw`) (schema_payments_raw_eventstream.json)
> *   **`payments_raw_ingestion_audit`** – ingestion pipeline telemetry (per EventID: status, partition, offset, timestamp) (schema_payments_raw_ingestion_audit.json)
> *   **`payments_raw_error_bucket`** – dead‑letter/error capture with raw payload and error classification/timestamp (schema_payments_raw_error_bucket.json)

Below are **drop‑in updates** for data modeling, KQL logic, Data Activator rules, Power BI, and compliance—*all keyed to those schemas*.

***

## 1) Canonicalization (KQL “clean view” over your raw tables)

Create a **reusable transformation** that:

*   Normalizes names (e.g., `AmountRaw` → `Amount`)
*   Maps `StatusCodeRaw` to business statuses (`APPROVED`/`DECLINED`/`ERROR`)
*   Pseudonymizes IDs (hashing customer/account identifiers)
*   Adds useful derived fields: event latency, hour, day, MCC, IP validity

```kusto
// ---- Canonical view over payments_raw_eventstream ----
let status_map = datatable(StatusCodeRaw:string, Status:string)
[
  // Tweak/extend as per your gateway codes
  "00","APPROVED",
  "0","APPROVED",
  "APPROVED","APPROVED",
  "05","DECLINED",
  "12","DECLINED",
  "14","DECLINED",
  "91","ERROR",
  "ERR","ERROR"
];

let payments_clean as (
    payments_raw_eventstream
    | project
        EventID,
        EventGeneratedTime,
        EventReceivedTime,
        PaymentID,
        Channel,
        SourceSystem,
        // PII/PCI-aligned pseudonymization (no raw values in analytics)
        CustomerIDHash       = hash(CustomerID),
        BeneficiaryIDHash    = hash(BeneficiaryID),
        SenderAccountIDHash  = hash(SenderAccountID),
        ReceiverAccountIDHash= hash(ReceiverAccountID),
        Amount               = todouble(AmountRaw),
        Currency             = tostring(CurrencyRaw),
        StatusCodeRaw        = tostring(StatusCodeRaw),
        StatusMessageRaw,
        FailureReasonRaw,
        MerchantID           = tostring(MerchantIDRaw),
        MerchantCategory     = tostring(MerchantCategoryRaw),
        DeviceID             = tostring(DeviceIDRaw),
        IPAddress            = tostring(IPAddressRaw),
        GeoLocation          = tostring(GeoLocationRaw),
        AuthMode             = tostring(AuthModeRaw),
        RawPayload
    | lookup kind=leftouter status_map on StatusCodeRaw
    | extend Status = iif(isempty(Status),
                          iif(toupper(StatusCodeRaw) == "APPROVED", "APPROVED", "DECLINED"),
                          Status)
    | extend EventLatencyMs = tolong(1000.0 * (EventReceivedTime - EventGeneratedTime)),
             HourOfDay     = datetime_part("hour", EventGeneratedTime),
             DayOfWeek     = dayofweek(EventGeneratedTime)
);
// Use payments_clean in downstream queries
```

> Uses **`payments_raw_eventstream`** and its exact columns (e.g., `AmountRaw`, `StatusCodeRaw`, `MerchantCategoryRaw`, `RawPayload`) from your schema. schema_payments_raw_eventstream.json)

***

## 2) Real‑Time Business Metrics (KQL)

### A. 1‑minute window KPIs per Channel/Country (if Country is in SourceSystem or Geo)

Adjust the `Country` derivation to your context (e.g., from `SourceSystem` or parse from `GeoLocationRaw`).

```kusto
let window = 1m;
payments_clean
| where EventGeneratedTime > ago(15m)
| summarize
    txn_count        = count(),
    approved         = countif(Status == "APPROVED"),
    declined         = countif(Status == "DECLINED"),
    error_tx         = countif(Status == "ERROR"),
    approval_rate    = 100.0 * approved / max(1, txn_count),
    total_amount     = sum(Amount),
    avg_event_latency_ms = avg(EventLatencyMs),
    p95_event_latency_ms = percentiles(EventLatencyMs, 95)
by bin(EventGeneratedTime, window), Channel, MerchantCategory
| order by EventGeneratedTime desc
```

> This query reads from the **canonical view built on `payments_raw_eventstream`** (event time fields and raw status/amount columns mapped above). (schema_payments_raw_eventstream.json)

### B. Velocity & Spike Detection (Z‑score by MerchantCategory)

```kusto
let w = 1m;
let base =
payments_clean
| where EventGeneratedTime > ago(2h)
| summarize volume = count() by bin(EventGeneratedTime, w), MerchantCategory;

base
| join kind=inner (
    base
    | summarize avg_volume = avg(volume), sd_volume = stdev(volume) by MerchantCategory
) on MerchantCategory
| extend z = iff(sd_volume == 0, 0.0, (volume - avg_volume) / sd_volume)
| where z >= 3.0
| project EventGeneratedTime, MerchantCategory, volume, avg_volume, z
| order by z desc
```

***

## 3) Pipeline Health & Latency (using the audit table)

Use **`payments_raw_ingestion_audit`** to track ingestion status, offsets, partition skew, and end‑to‑end latency to **IngestionTimestamp**. schema_payments_raw_ingestion_audit.json)

### A. Ingestion Success Rate and Lag by Partition (5 minutes)

```kusto
let w = 5m;
payments_raw_ingestion_audit
| where IngestionTimestamp > ago(1h)
| summarize
    events   = count(),
    failures = countif(toupper(IngestionStatus) !in ("SUCCESS","OK")),
    failure_rate = 100.0 * failures / max(1, events),
    max_offset   = max(Offset)
  by bin(IngestionTimestamp, w), PartitionID
| order by IngestionTimestamp desc, PartitionID asc
```

> Uses **`IngestionTimestamp`**, `PartitionID`, `Offset`, and `IngestionStatus` exactly as defined in **`payments_raw_ingestion_audit`**. schema_payments_raw_ingestion_audit.json)

### B. Join Event Time → Ingestion Time (end‑to‑end latency per EventID)

```kusto
payments_clean
| join kind=leftouter (
    payments_raw_ingestion_audit
    | project EventID, IngestionTimestamp
) on EventID
| extend FabricIngestLatencyMs = tolong(1000.0 * (IngestionTimestamp - EventReceivedTime))
| summarize
    p50_end_to_end_ms = percentile(FabricIngestLatencyMs, 50),
    p95_end_to_end_ms = percentile(FabricIngestLatencyMs, 95)
by bin(EventGeneratedTime, 5m)
| order by EventGeneratedTime desc
```

> Joins **EventID** from your **eventstream** table to the **audit** table to compute end‑to‑end ingestion latency. schema_payments_raw_eventstream.json), schema_payments_raw_ingestion_audit.json)

***

## 4) Error Handling & Quality (using the error bucket)

Analyze **`payments_raw_error_bucket`** to keep data quality and contract compliance in check. schema_payments_raw_error_bucket.json)

### A. Error Spike by Category

```kusto
let w = 5m;
payments_raw_error_bucket
| where ErrorTimestamp > ago(2h)
| summarize errors = count() by bin(ErrorTimestamp, w), ErrorCategory
| order by ErrorTimestamp desc
```

### B. Top Offending Payloads (for debugging)

```kusto
payments_raw_error_bucket
| where ErrorTimestamp > ago(1h)
| summarize cnt = count(), examples = make_set(ReceivedPayload, 3)
  by ErrorCategory
| top 10 by cnt desc
```

> Uses **`ErrorCategory`**, `ErrorTimestamp`, and `ReceivedPayload` straight from your error bucket schema. schema_payments_raw_error_bucket.json)

***

## 5) Data Activator → Logic Apps (aligned to your fields)

Create three **signals** (queries) and wire Data Activator rules:

1.  **Approval Rate Drop (Business)**
    *   Signal: the **1‑minute KPI** query from §2A (approval\_rate)
    *   Condition: `approval_rate < 90` for 2 consecutive minutes
    *   Payload: Channel, MerchantCategory, latest KPIs, link to Power BI

2.  **Ingestion Health (Platform)**
    *   Signal: **Audit** query from §3A (failure\_rate, max\_offset)
    *   Condition: `failure_rate > 1%` *or* partition lag anomaly vs baseline
    *   Action: Logic App → Teams + Email to Data Platform On‑Call

3.  **Error Spike (Quality)**
    *   Signal: **Error bucket** query from §4A
    *   Condition: `errors > threshold` for any `ErrorCategory`
    *   Action: Logic App → open ticket & attach `examples` (from §4B)

> These rules point to the exact tables/columns in your **eventstream**, **audit**, and **error bucket** schemas. schema_payments_raw_eventstream.json), schema_payments_raw_ingestion_audit.json), schema_payments_raw_error_bucket.json)

***

## 6) Power BI (DirectQuery to KQL) – model & visuals

**Dataset source:** KQL DB tables/views. Use **`payments_clean`** (view) for business visuals, **`payments_raw_ingestion_audit`** for platform health tiles, **`payments_raw_error_bucket`** for quality tiles. schema_payments_raw_eventstream.json), schema_payments_raw_ingestion_audit.json), schema_payments_raw_error_bucket.json)

**Pages**

*   **Command Center**:  
    Cards → TPS, Approval Rate, P95 Event Latency;  
    Line → TPS by Channel;  
    Bar → Declines by MerchantCategory;  
    Table → Top FailureReasonRaw.
*   **Latency & Health**:  
    Line → P95 end‑to‑end latency (from §3B);  
    Matrix → PartitionID × failure\_rate;  
    Card → max\_offset trend.
*   **Data Quality**:  
    Column → ErrorCategory counts;  
    Table → sample `ReceivedPayload` for debugging.

Use **Copilot (Power BI narrative)** to auto‑summarize the last 15 minutes—e.g., approval dip in a specific MerchantCategory with elevated p95 latency.

***

## 7) Eventstream routing/config (field mapping)

**Sources → Eventstream → Destinations**

*   **Destination 1:** KQL DB table **`payments_raw_eventstream`**; map producer fields 1:1 to your `…Raw` columns plus `EventID`, `EventGeneratedTime`, `EventReceivedTime`. schema_payments_raw_eventstream.json)
*   **Destination 2:** Error path → **`payments_raw_error_bucket`** when parsing/schema validation fails; populate `EventIDRaw`, `ReceivedPayload`, `ErrorCategory`, `ErrorDetails`, `ErrorTimestamp`. schema_payments_raw_error_bucket.json)
*   **Audit:** Emit ingestion metadata into **`payments_raw_ingestion_audit`** with `PartitionID`, `Offset`, `IngestionTimestamp`, `IngestionStatus`, `ErrorMessage` for failed ingestions. schema_payments_raw_ingestion_audit.json)

***

## 8) PCI/DSS & Data Protection—what changes with your schema

*   **No PAN/CVV present** (good). Keep it that way; treat **`CustomerID`/`AccountID`** as *sensitive identifiers*—use **hash()** in KQL as shown; restrict column‑level permissions for any raw identifiers. schema_payments_raw_eventstream.json)
*   **IP address** and **Geo** are personal data in many regimes; do not expose raw IPs beyond Ops:
    *   Show only **/24** masked or geo‑derived region in business visuals.
    *   Keep `RawPayload` and `ReceivedPayload` **out of Gold** models—use in Quality pages only. schema_payments_raw_eventstream.json), schema_payments_raw_error_bucket.json)
*   **Access**: separate workspaces or lakehouse folders for **raw vs curated**, apply **sensitivity labels** and least‑privilege roles. (Your audit table supports monitoring access/ingest health.) schema_payments_raw_ingestion_audit.json)

***

## 9) Optional Spark (Lakehouse) – curated Gold for batch/BI

If you also land the same events to a Lakehouse, mirror the **canonicalization** logic in Spark for a **Gold** table (5‑minute aggregates). Reference the same origin fields (`…Raw`) and IDs to stay consistent with **KQL**. schema_payments_raw_eventstream.json)

*Pseudocode sketch*

```python
# Read bronze (landing) that mirrors payments_raw_eventstream
# Derive: Amount, Status, hashes, MCC, EventLatencyMs, 5m aggregates
# Output: delta table gold_payments_5m for historical BI
```

***

## 10) GitHub & Deployment Pipeline – path names that match your tables

    fabric-rt-payments/
    ├─ analytics/
    │  ├─ kql/
    │  │  ├─ payments_clean.kql            # view from §1  (uses payments_raw_eventstream)
    │  │  ├─ kpi_windows.kql               # §2A, §2B
    │  │  ├─ ingest_health.kql             # §3A, §3B (uses payments_raw_ingestion_audit)
    │  │  └─ error_quality.kql             # §4A, §4B (uses payments_raw_error_bucket)
    ├─ data-activator/
    │  ├─ rule_approval_rate.json
    │  ├─ rule_ingest_health.json
    │  └─ rule_error_spike.json

All scripts reference **your exact table names** and columns for portability across Dev→Test→Prod in Fabric Deployment Pipelines. schema_payments_raw_eventstream.json), schema_payments_raw_error_bucket.json), schema_payments_raw_ingestion_audit.json)

***

## 11) What this gives your stakeholders

*   **Sales/Business:** Approval uplift & decline hotspots by **MerchantCategory**; velocity spikes and potential revenue at risk—clean of PII. schema_payments_raw_eventstream.json)
*   **Monitoring/Ops:** Real‑time SLA (event & ingestion latency), partition health, offset drift, error spikes, with **Logic Apps** auto‑routing to Teams/Email/Tickets using Data Activator triggers wired to **audit** and **error** tables. schema_payments_raw_ingestion_audit.json), schema_payments_raw_error_bucket.json)

***

## 12) Ready‑to‑use snippets you can paste now

### Create a **function/view** for reuse

```kusto
.create-or-alter function with (folder='payments') payments_clean_fn() { payments_clean }
```

> Wraps the canonicalization defined in §1 using **`payments_raw_eventstream`**. schema_payments_raw_eventstream.json)

### Approval‑rate signal for **Data Activator**

```kusto
payments_clean_fn()
| where EventGeneratedTime > ago(15m)
| summarize
    txn = count(),
    approved = countif(Status == "APPROVED"),
    approval_rate = 100.0 * approved / max(1, txn)
by bin(EventGeneratedTime, 1m), Channel, MerchantCategory
| where txn >= 20  // noise guard
```

> Uses canonicalized fields derived from your **raw eventstream** schema. schema_payments_raw_eventstream.json)

### Ingestion failure signal for **Data Activator**

```kusto
payments_raw_ingestion_audit
| where IngestionTimestamp > ago(15m)
| summarize events = count(), failures = countif(toupper(IngestionStatus) !in ("SUCCESS","OK"))
          by bin(IngestionTimestamp, 1m)
| extend failure_rate = 100.0 * failures / max(1, events)
| where failure_rate > 1.0
```

> Straight from your **ingestion audit** schema. schema_payments_raw_ingestion_audit.json)

### Error spike signal for **Data Activator**

```kusto
payments_raw_error_bucket
| where ErrorTimestamp > ago(30m)
| summarize cnt = count() by bin(ErrorTimestamp, 5m), ErrorCategory
| where cnt > 50
```

> Uses **error bucket** columns verbatim. schema_payments_raw_error_bucket.json)

***

## 13) Quick compliance checklist (with your fields)

*   **No storage of PAN/CVV**; keep it that way.
*   **Hash** (`hash()`) all customer/account IDs for analytics outputs (`CustomerIDHash`, `SenderAccountIDHash`, etc.). schema_payments_raw_eventstream.json)
*   **Segregate** access to `RawPayload`/`ReceivedPayload`; limit to Ops/Quality pages only. schema_payments_raw_eventstream.json), schema_payments_raw_error_bucket.json)
*   **Audit & monitoring:** rely on **`payments_raw_ingestion_audit`** for ingestion governance dashboards. schema_payments_raw_ingestion_audit.json)

***
