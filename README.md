# FinPay — Financial Payment ETL Pipeline

**Project Status: v1 completed; v2 in progress

**This documentation only has structured brief summary. Takes 10-15mins read.

## 1. Project Overview

FinPay (short for FINancial PAYment) is a fintech data engineering portfolio project designed to simulate the event-driven ingestion, incremental batch processing, continuous data validation and development of analytical data warehouse.

The project demonstrates practical data engineering concepts using Python, AWS, Apache Spark, PySpark, PostgreSQL and Git, emphasising with incremental load processing, ensuring data quality, idempotency, event-time management, fault-tolerance and dimensional data modelling.

The primary objective is to build a reliable and scalable payment data pipeline while addressing real-world engineering challenges such as duplicate events, invalid transactions, late-arriving data, incremental processing, data consistency and performance optimization. 

The pipeline processes synthetic payment lifecycle events, cleans and transforms raw transactional data into structured dataset applicable for financial reports and BI apps.

## 2. Business Problem

Financial payment systems generate multiple events throughout a transaction lifecycle.

Real world financial payment systems that are built to receive multiple transactional events across several payment channels like UPI, debit/credit card, Net banking, etc often face several engineering challenges:
- Duplicate records/events caused by multiple retries or repeated message deliveries (explained in AWS section).
- Invalid transaction amounts and missing fields and attributes.
- Late-arriving events (checkpoint, watermark, etc).
- Single transaction containing multiple lifecycle events (fact and dimension tables).
- Incremental batch processing without repeated previously processed files (idempotency).
- Preserving customer information (SCD Type 1 & 2).
- Failure recovery from partial pipeline run.

The payment events must be collected, validated and transformed into reliable datasets that support:

- Payment transaction monitoring
- Transaction lifecycle tracking
- Payment method analysis
- Financial reporting
- Data quality monitoring
- Transaction reconciliation

## 3. Project Objective
- Phase 1: Simulate payment ingestion and lifecycle events; 
- Phase 2: Demonstrate AWS ingestion using services like IAM, S3, SQS, Lambda, DLQ (Dead Letter Queue).
- Phase 3: Implement incremental data processing using PySpark.
- Phase 4: Perform data validation and event-level deduplication.
- Phase 5: Maintain persistent checkpoints and watermarks.
- Phase 6: Demonstrate how to prevent older events from overwriting newer transaction states.
- Phase 7: Introduce and develop fact and dimension tables.
- Phase 8: Implement SCD Type 1 & Type 2.
- Phase 9: Experiment distributed data processing and Spark Optimization techniques.
- Phase 10: Future enhancements in v2.

**Note: This entire project is intentionally designed to include above objectives and their solutions only for practical study focusing on PySpark concepts. 
The real world pipeline may NOT:
  - Need to look exactly like this architecture
  - Need to have all the above challenges or business use-cases for it to incorporate every concept in it.

Every problem and data flow is simulated by me synthetically so it's easier to explore, evaluate and demonstrate Spark concepts.**


## 4. Project Architecture

<img width="1536" height="1024" alt="FinPay Data Engineering Architecture" src="https://github.com/user-attachments/assets/96dd56c2-823b-487c-b088-5e318a491064" />

### AWS Event-Driven Ingestion

Python Event Producer → Amazon SQS → AWS Lambda → Amazon S3 Raw Layer
Failed SQS messages → Dead-Letter Queue (DLQ)

Implemented and tested independently using AWS SQS, S3, DLQ, IAM and Lambda.

### Local Data Processing

Raw JSONL Files → Incremental File Discovery → Checkpoint Reading → PySpark Processing → Data Quality Validation → Deduplication → Event-Time classification → Watermark Calculation → Persistent watermark → PostgreSQL payment event history → Transaction Fact and customer/merchant dimensional tables → analytical data model

### Planned Curated Layer

Incremental Processing → PostgreSQL → Analytical and Reporting Datasets

The AWS ingestion and local PySpark processing components have been tested separately. 
(*Full cloud-to-processing integration is not currently operational as AWS account is closed*).

## 5. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Synthetic event generation and ETL orchestration |
| Amazon SQS | Asynchronous event ingestion |
| Amazon SQS DLQ | Failed message isolation that exceeded retry threshold |
| AWS Lambda | Event consumption and raw data ingestion |
| Amazon S3 | Raw event storage |
| AWS IAM | Access and permission management |
| Apache Spark | Distributed data processing |
| PySpark | Data transformations, data validation, analytical processing and performance experiments |
| JSON / JSONL | Event data formats |
| PostgreSQL | Planned curated data storage |
| Git and GitHub | Version control and project documentation |
| VS Code | Development environment |

## 6. Dataset design
This project has synthetic 5000 financial transaction generated through Python.
The dataset contains simulated 5000 transaction progressing through three standard lifecycle stages:

```text
PAYMENT_INITIATED
        ↓
 PAYMENT_AUTHORIZED
        ↓
 PAYMENT_COMPLETED

```

5000 transaction with each event cycle = 5000*3 = 15,000 records;
Intentionally simulated discrepancy records: 
- Injected duplicated events = 100
- Invalid amount records = 50
- Missing field records = 50
- Late-event candidates = 100
  Total generated event records = 15300

Batch processing - 3040 raw records processed in 5 batch each.

This enables event-level and transaction-level processing.

## 7. Implementation Milestones

### 7.1 Phase 1 — Payment Event Generation and Lifecycle Simulation

**<ins> Business Problem </ins>**

- Financial payment systems generate multiple events throughout a transaction's lifecycle. A realistic dataset is required to simulate these events and the data quality challenges associated with payment processing.

**<ins>Core Concept**</ins>

- Event-driven data generation, transaction lifecycle modelling and synthetic test data preparation.

**<ins>Implementation**</ins>

- Developed Python-based event producers to generate payment events with unique event identifiers, shared transaction identifiers, timestamps and payment attributes. Introduced controlled data discrepancies across five input batches.

**<ins>Result**</ins>

- Generated 15,300 synthetic payment event records, including duplicates, invalid amounts, missing attributes and late-event candidates, providing a controlled dataset for pipeline testing.

### 7.2 Phase 2 — AWS Event-Driven Ingestion

**<ins>Business Problem**</ins>

- Payment producers and downstream processing systems must operate independently while accommodating asynchronous message delivery, processing failures and retries.

**<ins>Core Concept**</ins>

- Event-driven architecture, asynchronous message processing, at-least-once delivery and failed-message isolation.

**<ins>Implementation**</ins>

- Configured AWS IAM users, roles and permissions.

- Published payment events to Amazon SQS using Python and Boto3.

- Implemented AWS Lambda to consume messages and write raw events to Amazon S3.

- Configured a Dead Letter Queue to isolate repeatedly failed messages.

**<ins>Result**</ins>

- Successfully demonstrated asynchronous payment ingestion, raw event storage in S3 and failed-message redirection to a DLQ. - The AWS ingestion component was tested independently of the local processing pipeline.

### 7.3 Phase 3 — Incremental Data Processing Using PySpark

**<ins>Business Problem**</ins>

- Reprocessing the entire source dataset whenever new payment events arrive introduces unnecessary computational overhead and redundant processing.

**<ins>Core Concept**</ins>

- Incremental ETL, batch processing and separation of previously processed data from newly arriving data.

**<ins>Implementation**</ins>

- Developed a Python-managed incremental processing framework that discovers new JSONL files and processes them using PySpark DataFrame transformations.

**<ins>Result**</ins>

- Successfully processed three incremental input batches containing a combined 9,120 raw records, without requiring previously completed files to be processed again during normal execution.

### 7.4 Phase 4 — Data Validation and Event-Level Deduplication

**<ins>Business Problem**</ins>

- Invalid transaction amounts, missing identifiers and duplicate payment events can compromise data integrity and lead to inaccurate financial reporting.

**<ins>Core Concept**</ins>

- Data quality validation, within-batch deduplication, cross-batch deduplication and idempotent loading.

**<ins>Implementation**</ins>

- Implemented PySpark validation rules for payment amounts and mandatory attributes. Combined event-level deduplication with PostgreSQL primary key constraints and conflict-aware insertion to prevent repeated events from being persisted.

**<ins>Result**</ins>

- The initial batch of 3,040 records was reduced to 3,017 accepted events after validation and deduplication. Replaying the accepted dataset did not introduce additional database records.

### 7.5 Phase 5 — Persistent Checkpoints and Watermarks

**<ins>Business Problem**</ins>

- Incremental pipelines must retain processing progress across executions while handling events that arrive later than expected. Without persistent state, pipelines may repeatedly process files or incorrectly classify late events.

**<ins>Core Concept**</ins>

- Checkpoint management, event time versus arrival order, allowed lateness and persistent watermarking.

**<ins>Implementation**</ins>

- Maintained processed filenames and global maximum event timestamps in persistent JSON state files.
- Implemented a 30-minute allowed lateness threshold and classified incoming events against the previously persisted watermark.

**<ins>Result**</ins>

- Successfully maintained processing progress across batch executions and prevented watermark regression when subsequent batches contained older events.
- Late-arriving events were classified and retained for downstream processing.

After processing the first two batches:

| Arrival Classification | Persisted Events |
|---|---|
| On-time events | 3,017 |
| Late-arriving events | 3,010 |
| Total accepted events | 6,027 |

### 7.6 Phase 6 — Transaction State Management and Protected UPSERT

**<ins>Business Problem**</ins>

- Payment events may arrive out of chronological order.
- An older event must not overwrite a more recent transaction state, as this could incorrectly revert a completed payment to an earlier lifecycle stage.

**<ins>Core Concept**</ins>

- Latest-record selection, window functions, conditional UPSERT, SQL MERGE and timestamp-based conflict resolution.

**<ins>Implementation**</ins>

- Used PySpark ROW_NUMBER to identify the latest event per transaction.
- Implemented PostgreSQL UPSERT with timestamp-based conditions and a deterministic secondary ordering.
- SQL MERGE was also demonstrated independently.

**<ins>Result**</ins>

- Successfully demonstrated insertion of new transactions, updates from newer events and protection against older events overwriting the latest transaction state.

### 7.7 Phase 7 — Fact and Dimension Table Development

**<ins>Business Problem**</ins>

- A single payment transaction generates multiple lifecycle events.
- Direct aggregation of event-level payment amounts can result in financial double-counting and inefficient analytical queries.

**<ins>Core Concept**</ins>

- Dimensional modelling, fact table grain, business keys, surrogate keys and historical backfill.

**<ins>Implementation**</ins>

- Separated payment event history from transaction-level analytical data.
- Developed a transaction fact table containing the latest payment state, alongside customer and merchant dimensions.

| Table | Grain |
|---|---|
| payment_events | One record per accepted event |
| fact_payments | One record per transaction |
| dim_customer | One record per customer version |
| dim_merchant | One record per merchant |

**<ins>Result**</ins>

- Historical backfill transformed 6,027 accepted payment events into 2,027 unique transaction records.
- Subsequent incremental processing increased the fact table to 3,036 unique transactions.

### 7.8 Phase 8 — Slowly Changing Dimensions (SCD Type 1 and Type 2)

**<ins>Business Problem**</ins>

- Customer and merchant attributes may change over time.
- Some business requirements require only the latest information, while others require historical attributes to be preserved for accurate reporting.

**<ins>Core Concept**</ins>

- Slowly Changing Dimensions, historical data preservation, surrogate keys, effective date ranges and current-record indicators.

**<ins>Implementation**</ins>

- Implemented SCD Type 1 for merchant attributes using conflict-aware updates.

- Implemented SCD Type 2 for customer attributes using transactional record expiration and insertion.

- Enforced a single active customer version through a partial unique index.

**<ins>Result**</ins>

- Successfully demonstrated merchant attribute updates without creating additional merchant records, and customer attribute changes while preserving historical versions.

- Historical fact-to-dimension mapping and automatic dimension maintenance remain under development.

### 7.9 Phase 9 — Distributed Processing and Spark Optimization

**<ins>Business Problem**</ins>

- Large-scale data processing can introduce performance bottlenecks through excessive shuffling, uneven partition distribution, expensive joins and repeated computations.

**<ins>Core Concept**</ins>

- Distributed execution, partition management, join optimization, caching and Spark execution plan analysis.

**<ins>Implementation**</ins>

- Conducted local PySpark experiments to evaluate broadcast joins, repartitioning, coalescing, caching and unpersisting.
- Explored additional concepts including data skew, salting, sort-merge joins and Adaptive Query Execution.

**<ins>Result**<ins>

- Verified broadcast join execution through the Spark physical execution plan, observed partition redistribution and demonstrated cached DataFrame reuse.

| Optimization Technique | Validation |
|---|---|
| Broadcast Join | BroadcastHashJoin verified |
| Repartition | Record redistribution across partitions |
| Coalesce | Partition reduction |
| Cache | Intermediate DataFrame reuse |
| Unpersist | Cached storage release |


*Disclaimer: These experiments were conducted in a local Spark environment and do not represent production-scale performance benchmarks.*

## 7.10 Phase 10 — Future Enhancements (Version 2)

**<ins>Business Problem**</ins>

- Production-oriented financial pipelines require stronger automation, schema management, data reconciliation, historical consistency and failure recovery mechanisms.

**<ins>Core Concept**</ins>

- Pipeline reliability, scalability, observability, orchestration and automated data management.
- Planned Implementation
- Change Data Capture (CDC).
- Schema evolution and explicit schema enforcement.
- Historical surrogate-key mapping.
- Automated dimension maintenance.
- Persistent rejected-record storage.
- Automated source-to-target reconciliation.
- Atomic checkpoint and watermark management.
- Failure recovery and replay testing.
- Docker-based deployment.
- Apache Airflow orchestration.
- Business intelligence dashboard integration.
- Processing and validation of the remaining input batches.

**<ins>Expected Result**</ins>

- A more automated, reliable and reproducible data engineering pipeline with improved data governance, operational visibility and scalability.


## 8. Current Project Status

- The core incremental payment processing pipeline is operational in a local development environment.

- AWS ingestion was previously implemented and tested independently. Now it's not operational as AWS account is closed. SCD Type 1 and Type 2 were demonstrated separately from the incremental pipeline.

- The current implementation uses Python-managed incremental batch processing rather than native Spark Structured Streaming.

- Further enhancements and comprehensive end-to-end validation are planned for Version 2.

## Repository

- Detailed source code, implementation scripts and supporting documentation are maintained within this repository.

- For more technical design decisions, concept definitions, implementation walkthroughs, business case scenarios, edge cases, debugging experiences and my thoughts on every segment in Layman's terms, refer to my semi-professional "Finpay project Journal" (to be uploaded in few days).
