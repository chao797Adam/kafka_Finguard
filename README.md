# FinGuard — Streaming Fraud Detection & Transaction Monitoring

An end-to-end streaming data engineering portfolio project built with **Apache Kafka (Confluent Cloud), Databricks Free Edition, Lakeflow Spark Declarative Pipelines (formerly DLT), PySpark Structured Streaming and Delta Lake**.

The pipeline ingests simulated credit card transactions and fraud watchlist files, applies data quality rules, detects suspicious transactions, calculates event-time transaction counts and delivers automated email notifications.

The project adapts a reference tutorial to Databricks Free Edition, with an alternative customer ingestion approach and independent SQL reconciliation of streaming results.

## 1. Architecture & Technology Stack

### End-to-End Architecture

![FinGuard streaming pipeline architecture and lineage](Assets/linearge.png)

The actual Databricks pipeline lineage above shows the source streams, Bronze and Silver transformations, Gold alert and aggregation models, and both email notification sinks. The customer materialized view is supplied by a separate pipeline. The displayed execution metrics are explained in Section 8.

| Component | Technology / approach |
|---|---|
| Event ingestion | Python producers, Confluent Cloud Kafka |
| File ingestion | Databricks Auto Loader, JSON, Unity Catalog Volumes |
| Storage and governance | Delta Lake, Unity Catalog |
| Transformation and orchestration | Lakeflow Spark Declarative Pipelines, PySpark |
| Streaming processing | Stream-static joins, stream-stream joins, event-time windows, watermarks |
| Data quality | Pipeline expectations, independent SQL reconciliation |
| Notification | Custom `foreach_batch_sink`, Gmail SMTP |
| Credential management | Databricks Secret Scope |

## 2. Source Data & Incremental Ingestion

### 2.1 Kafka transactions — event-level ingestion

Python producers generate simulated normal transactions, high-value transactions and fraudulent-card transactions. Events are published to the Kafka topic `credit_card_transactions` and consumed by Spark Structured Streaming.

The Bronze streaming table preserves the Kafka payload and metadata, including topic, partition, offset, Kafka timestamp and ingestion timestamp. Kafka offsets and pipeline-managed checkpoints track streaming progress across ordinary refreshes.

Core ingestion pattern (abbreviated):

```python
import json

config = json.loads(dbutils.secrets.get(
    scope="finguard-scope", key="kafka_connection_details"
))

transactions = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", config["bootstrap_servers"])
    .option("subscribe", config["topic"])
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("startingOffsets", "earliest")
    # SASL JAAS authentication is configured in the Bronze source code.
    .load()
)
```

`startingOffsets` applies when a new streaming query starts without existing progress; subsequent refreshes resume from checkpointed offsets.

### 2.2 Fraud watchlist — file-level ingestion

A Python generator converts watchlist CSV records into individual JSON files in a Unity Catalog Volume:

```text
/Volumes/finguard/source/fraud_watchlist/source_data/
```

Auto Loader discovers and incrementally processes incoming files:

```python
watchlist = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.inferColumnTypes", "true")
    .load("/Volumes/finguard/source/fraud_watchlist/source_data/")
)
```

The Bronze model captures source file paths and ingestion timestamps for traceability. The generator attempts to resume from the highest existing watchlist ID. File-level incremental ingestion does not guarantee business-key uniqueness if the generator emits duplicate records under new filenames.

### 2.3 Customer ingestion — Databricks Free Edition adaptation

The reference tutorial uses PostgreSQL and Lakeflow Connect with cursor-based incremental ingestion and SCD Type 1. In this implementation, the connector setup was blocked by managed-storage restrictions in the Free Edition environment.

Instead, customer records were initialized directly in `finguard.bronze.customers` using Databricks SQL. Customer changes were applied through SQL inserts and updates, and a separate pipeline produces the Silver customer materialized view.

```python
@dp.materialized_view(name="finguard.silver.customers")
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
def customers_silver():
    return spark.read.table("finguard.bronze.customers")
```

The excerpt illustrates the materialization pattern; the actual model also selects customer attributes, converts the account opening date and adds ingestion metadata. This is a static reference-data alternative, **not an automated PostgreSQL CDC implementation**.

Customer validation using the tutorial's risk threshold returned 19 high-risk customers, matching the reference result:

```sql
SELECT COUNT(*) AS high_risk_count
FROM finguard.silver.customers
WHERE risk_score > 70;
```

![High-risk customer validation](Assets/risk_score_customer.png)

## 3. Medallion Architecture & Data Quality

| Layer | Tables / outputs | Responsibility |
|---|---|---|
| Bronze | `transactions`, `fraud_watchlist`, `customers` | Raw ingestion and source metadata |
| Silver | `transactions`, `fraud_watchlist`, `customers` | JSON parsing, type conversion, standardization and quality rules |
| Gold | `high_value_transactions_alert`, `fraud_card_alert`, `transaciton_count_by_minute`, `transaciton_count_by_minute_sliding_window` | Fraud rules and event-time transaction metrics |
| Notification | `email_notifier_sink`, `fraud_email_notifier_sink` | Downstream email delivery, outside the Medallion storage layers |

The Silver transaction model parses Kafka JSON using an explicit schema. Four expectations drop records with missing identifiers, while the amount expectation monitors invalid amounts without dropping them.

```python
@dp.table(name="finguard.silver.transactions")
@dp.expect_or_drop("valid_transaction_id", "transaction_id IS NOT NULL")
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("valid_card_number", "card_number IS NOT NULL")
@dp.expect_or_drop("valid_merchant_id", "merchant_id IS NOT NULL")
@dp.expect("valid_amount", "amount > 0")
```

The Silver watchlist model standardizes identifiers and risk/action fields, converts `effective_from` into a timestamp and retains source metadata.

## 4. Fraud Detection — Stateless & Stateful Processing

### 4.1 High-value transaction alert — stream-static join

Streaming transactions are enriched with static customer reference data. A transaction generates an alert when its amount exceeds the customer's configured transaction limit.

```python
transactions = spark.readStream.table("finguard.silver.transactions")
customers = spark.read.table("finguard.silver.customers")

alerts = (
    transactions.join(customers,
        transactions.customer_id == customers.customer_id, "left")
    .filter(F.col("amount") > F.col("transaction_limit"))
)
```

This rule is stateless with respect to streaming history: it evaluates individual transactions against customer reference attributes.

### 4.2 Fraud card alert — stateful stream-stream join

Two independently arriving streams are joined using the transaction card number and the watchlist entity ID. The matched records are then enriched with static customer data.

```python
transactions = spark.readStream.table("finguard.silver.transactions")
watchlist = spark.readStream.table("finguard.silver.fraud_watchlist")
customers = spark.read.table("finguard.silver.customers")

t = transactions.withWatermark("transaction_timestamp", "5 minutes")
w = watchlist.withWatermark("effective_from", "5 minutes")

fraud_detected = (
    t.join(w, t.card_number == w.entity_id, "inner")
     .join(customers, t.customer_id == customers.customer_id, "left")
)
```

Unlike a stream-static join, a stream-stream join retains state across micro-batches so that events arriving at different times can match. The current implementation uses equality matching without a bounded event-time join condition; the watermarks alone do not guarantee bounded join state.

A watchlist record does not automatically generate an alert. A matching transaction is required. These rules identify suspicious activity, not confirmed fraud.

## 5. Stateful Streaming Aggregation

Both Gold aggregation models calculate the same metric: `COUNT(*)` of transactions. They differ in how event-time windows are assigned.

| Feature | Tumbling window | Sliding window |
|---|---|---|
| Window duration | 1 minute | 5 minutes |
| Slide interval | 1 minute | 1 minute |
| Overlap | None | 4 minutes |
| Windows per event | 1 | 5 |
| Watermark delay | 5 minutes | 5 minutes |
| Purpose | Per-minute transaction reporting | Rolling transaction-volume monitoring |

```python
transactions = spark.readStream.table("finguard.silver.transactions")
stream = transactions.withWatermark("transaction_timestamp", "5 minutes")

# Tumbling window
minute_counts = stream.groupBy(
    F.window("transaction_timestamp", "1 minute")
).agg(F.count("*").alias("transaction_count"))

# Sliding window
rolling_counts = stream.groupBy(
    F.window("transaction_timestamp", "5 minutes", "1 minute")
).agg(F.count("*").alias("transaction_count"))
```

Both models flatten the window struct into `window_start` and `window_end` columns. Spark maintains intermediate aggregation state across micro-batches. In append-mode window aggregation, finalized results become available as the event-time watermark advances past the window boundary. Waiting in wall-clock time alone does not advance the watermark.

Sliding windows deliberately allow a transaction to participate in multiple overlapping windows, reducing sensitivity to fixed time boundaries. Counts across overlapping windows should not be summed as unique transaction totals.

## 6. Custom Email Notification Sinks

The Gold alert tables feed two independent custom `foreach_batch_sink` implementations. Each sink formats alert records into HTML email messages and delivers them through Gmail SMTP with TLS.

```python
APP_PASSWORD = dbutils.secrets.get(
    scope="finguard-scope", key="gmail_api_key"
)

@dp.append_flow(target="email_notifier_sink")
def high_value_alert_stream():
    return spark.readStream.table(
        "finguard.gold.high_value_transactions_alert"
    )

@dp.append_flow(target="fraud_email_notifier_sink")
def fraud_card_alert_stream():
    return spark.readStream.table("finguard.gold.fraud_card_alert")
```

The sink implementations collect micro-batch records, build dynamic alert messages and call the SMTP sender. During testing, both notification types were routed to a controlled test inbox rather than the customer addresses in the dataset.

Kafka credentials and the Gmail App Password are retrieved from Databricks Secret Scope `finguard-scope`. Configure your own credentials, sender address and workspace paths before deployment; never commit actual credentials.

## 7. Streaming Data Validation & Reconciliation

Because Kafka transactions are dynamically generated, transaction counts and alert counts are not expected to match the reference tutorial. Validation instead compares the pipeline's outputs with its own source data and business rules.

The following independent batch SQL recalculates transaction counts directly from Silver for each existing Gold window:

```sql
SELECT
    g.window_start,
    g.window_end,
    g.transaction_count AS gold_count,
    COUNT(s.transaction_id) AS actual_count,
    CASE WHEN g.transaction_count = COUNT(s.transaction_id)
         THEN 'PASS' ELSE 'FAIL' END AS validation
FROM finguard.gold.transaciton_count_by_minute g
LEFT JOIN finguard.silver.transactions s
    ON s.transaction_timestamp >= g.window_start
   AND s.transaction_timestamp < g.window_end
GROUP BY g.window_start, g.window_end, g.transaction_count
ORDER BY g.window_start;
```

The same SQL is used for the sliding model by replacing the Gold table with `finguard.gold.transaciton_count_by_minute_sliding_window`. Silver rejects null transaction IDs, making `COUNT(transaction_id)` suitable for this reconciliation.

### 7.1 Tumbling window validation — 9/9 PASS

![Tumbling window reconciliation](Assets/tumbling_window_validation.png)

### 7.2 Sliding window validation — 38/38 PASS

![Sliding window reconciliation](Assets/sliding_window_validation.png)

The initial validation confirmed that all 47 emitted aggregation windows matched their corresponding Silver transaction counts. This validates the accuracy of existing windows, not the completeness of all expected windows or the behavior under deliberately late events.

## 8. End-to-End Incremental Pipeline Validation

A subsequent ordinary pipeline refresh processed both source streams and exercised all four Gold models and both notification sinks.

The pipeline lineage screenshot in Section 1 shows the execution metrics for this refresh. The following table summarizes those results.

| Stage | Output | Records in this refresh |
|---|---|---:|
| Bronze | Transactions | 30 |
| Bronze | Fraud watchlist | 8 |
| Silver | Transactions | 30 |
| Silver | Fraud watchlist | 8 |
| Gold | High-value transaction alerts | 1 |
| Gold | Fraud card alerts | 1 |
| Gold | Tumbling windows | 1 |
| Gold | Sliding windows | 5 |
| Notification | High-value email sink | 1 |
| Notification | Fraud email sink | 1 |

**Result:** all 10 processing nodes completed successfully, with zero errors and zero warnings. One email of each alert type was received in the test inbox. The customer materialized view is an external dependency of this streaming pipeline.

Newly emitted aggregation windows may correspond to earlier events finalized by watermark advancement, rather than only the latest 30 transactions. The 9/9 and 38/38 reconciliation screenshots are from an earlier validation run, not this final refresh.

## 9. Repository Structure & Execution

```text
.
├── Assets/
├── finguard_customers_pipeline/
│   └── silver/customers_silver.py
├── finguard_streaming/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── alert/
├── fraud_watchlist_file_generator/
├── .gitignore
└── README.md
```

The repository focuses on the Databricks pipeline implementation and watchlist generator. The local Kafka producers, customer initialization SQL and credential setup notebooks are not included in the current repository scope, so this is not a fully self-contained deployment package.

To reproduce the workflow, provision a Kafka topic and compatible transaction producer, initialize the customer table, configure the Unity Catalog schemas and Volume, set up the required secrets, run the customer pipeline, and then run the streaming pipeline. Ordinary triggered refreshes were used for incremental validation; continuous execution was also explored.

The original `transaciton` spelling in the two aggregation table names is retained to match the deployed pipeline.

## 10. Design Considerations & Limitations

- **Customer reference data:** SQL initialization replaces automated source-database ingestion; no PostgreSQL CDC or automated cursor synchronization is implemented.
- **Stream-stream state:** the equality-only watchlist join lacks a bounded time condition and explicit watchlist validity/status filtering. A production design should define validity semantics and state retention requirements.
- **File-level versus row-level uniqueness:** Auto Loader tracks incoming files, not unique watchlist IDs. Repeated business records from the generator require additional deduplication; generator resume behavior remains to be verified.
- **Watermark testing:** aggregation accuracy was reconciled, but controlled late-event, window completeness and failure-recovery tests remain future work.
- **Email reliability:** SMTP delivery is a side effect; retries may cause duplicate notifications. Production delivery would benefit from an idempotent alert ledger, retry handling and a scalable delivery service rather than driver-side collection.
- **Security and scope:** this is a simulated portfolio project, not a production banking system. Only reviewed, authorized synthetic data and sanitized code/screenshots should be published. Dashboard development is outside the implemented scope.
- **Cloud-native streaming alternative:** This project uses Confluent Cloud as the managed Kafka platform. In an Azure-native architecture, Azure Event Hubs with its Kafka-compatible endpoint could be used as an alternative, with appropriate changes to connection and authentication configurations while retaining the core Spark Structured Streaming processing logic.

## Acknowledgements

This project is adapted from the FinGuard streaming fraud detection
reference tutorial.

**Reference Tutorial:**
[FinGuard Streaming Fraud Detection — YouTube](https://www.youtube.com/watch?v=SsE5ZfxtiOI)

The Free Edition customer-ingestion alternative, independent SQL
reconciliation and documented incremental execution results reflect
the implementation presented here.

Original tutorial code and datasets remain subject to their
respective redistribution terms.
