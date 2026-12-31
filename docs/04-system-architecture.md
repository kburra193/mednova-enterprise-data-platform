# 04. System architecture

Labels: **LOCAL**, **CLOUD**, **CONCEPT**, **OPTIONAL LAB** (see [README](../README.md)). Nothing here is built yet.

## 1. Principles

1. **Local first.** The whole core platform runs without a cloud account.
2. **Raw data is immutable.** Anything downstream can be rebuilt from Bronze.
3. **Idempotent by design.** Retries and reruns are normal, not exceptional.
4. **One owner per dataset.** Each store has a single clear job.
5. **Cloud replaces adapters, not logic.** Transformation code reads and writes through a storage path that can be a local folder or S3.

## 2. System context

```mermaid
flowchart TB
    subgraph Sources[Synthetic sources]
      F[Facility batch files]
      O[Claims operational DB]
      R[Payer response documents]
      E[Claim status events]
    end
    Sources --> PLAT[MedNova data platform]
    PLAT --> RC[Revenue cycle staff]
    PLAT --> EX[Executives]
    PLAT --> AN[Analysts]
    ENG[Data engineer] --> PLAT
```

## 3. Local architecture (LOCAL)

```mermaid
flowchart LR
    GEN[Python generator] --> FILES[landing folder<br/>CSV and JSON]
    GEN --> PG[(PostgreSQL<br/>oltp and ops)]
    GEN --> MG[(MongoDB<br/>payer responses)]
    GEN --> EV[events folder<br/>NDJSON]
    FILES --> ING[Ingestion jobs]
    PG --> ING
    MG --> ING
    ING --> BR[(Bronze)]
    EV --> SS[Spark Structured Streaming] --> BR
    BR --> SV[PySpark: validate, dedupe] --> SI[(Silver)]
    SV --> Q[(Quarantine)]
    SI --> GD[PySpark: model] --> GO[(Gold)]
    GO --> MART[(PostgreSQL mart)]
    MART --> API[FastAPI]
    PG --> API
    API --> UI[React + TypeScript]
    ING -. run metadata .-> PG
    SV -. run metadata .-> PG
    GD -. run metadata .-> PG
```

### Who owns what

| Store | Holds | Why not somewhere else |
|---|---|---|
| PostgreSQL `oltp` | Current claims as an application would store them | Needs transactions and constraints |
| PostgreSQL `ops` | Run log, watermarks, processed files, quality results | Small, relational, transactional |
| PostgreSQL `mart` | Copy of Gold for local serving | Lets the API work without Snowflake |
| MongoDB | Payer responses whose shape differs by payer | Demonstrates document modelling |
| Parquet lake | Bronze, Silver, Gold history | Cheap, columnar, replayable |
| Snowflake (CLOUD) | Cloud analytical warehouse | Elastic SQL and governance features |

Honest note: PostgreSQL `jsonb` could replace MongoDB here. MongoDB is included because the role asks for NoSQL experience.

## 4. Medallion layers

| Layer | Contents | Rules | Format |
|---|---|---|---|
| Bronze | Data as received, plus `_source`, `_batch_id`, `_ingested_at`, `_file_name` | Append only; no business changes; CSV values kept as strings | Parquet, partitioned by source and ingest date |
| Silver | Typed, conformed, deduplicated entities | Common schema across facilities; bad rows quarantined | Parquet, partitioned by service month |
| Gold | Star schema and aggregates | Business logic and KPIs | Parquet, then loaded to mart or Snowflake |

The original landing files are also kept unchanged, so parsing mistakes can be replayed.

**Trade-off:** plain Parquet has no transactions or row-level updates. Silver and Gold are therefore rebuilt per affected partition: write to a temporary location, validate, then swap. Delta Lake or Apache Iceberg solve this properly; Delta appears in the Databricks lab.

## 5. Batch data flow

```mermaid
sequenceDiagram
    participant S as Scheduler or CLI
    participant I as Ingest
    participant O as ops schema
    participant L as Lake
    participant T as Transform
    participant M as Mart
    S->>I: start batch
    I->>O: has this file checksum succeeded before?
    alt already processed
        I-->>S: skip
    else new
        I->>L: write Bronze
        I->>O: record batch and counts
        S->>T: transform batch
        T->>L: write Silver and quarantine
        T->>L: write Gold
        T->>O: reconcile and record results
        alt reconciliation passes
            T->>M: publish in one transaction
        else fails
            T-->>S: fail run, previous Gold stays live
        end
    end
```

For database extracts: read rows where `updated_at` is greater than the watermark minus a small overlap, deduplicate downstream, and advance the watermark only after success.

## 6. Streaming data flow

Local version (LOCAL) uses files as the stream. It teaches checkpoints and deduplication, but it is **not** a message broker.

```mermaid
sequenceDiagram
    participant P as Producer
    participant B as Stream<br/>folder locally, Kinesis in AWS
    participant C as Consumer<br/>Spark locally, Lambda in AWS
    participant Z as Bronze
    participant X as Dead letter
    P->>B: claim status event (event_id, claim key, event_time)
    B->>C: micro-batch
    alt valid schema
        C->>Z: write events
    else invalid
        C->>X: store payload and reason
    end
    Note over Z: Silver deduplicates on event_id and<br/>orders by event_time, not arrival time
```

Delivery is **at least once**, so duplicates are expected and removed downstream.

## 7. AWS architecture (proposed, CLOUD in Phase 8)

```mermaid
flowchart LR
    U[Uploader script] --> S3L[(S3 landing)]
    S3L -->|ObjectCreated| LV[Lambda: validate]
    LV -->|valid| S3B[(S3 bronze)]
    LV -->|invalid| S3Q[(S3 quarantine)]
    PR[Event producer] --> K[Kinesis Data Stream]
    K --> LS[Lambda: stream consumer]
    LS --> S3B
    LS -->|after retries| DLQ[SQS dead letter queue]
    S3B --> SP[Spark job run from laptop]
    SP --> S3G[(S3 silver and gold)]
    S3G --> SF[(Snowflake external stage and COPY INTO)]
    LV -.-> CW[CloudWatch logs, metrics, alarms]
    LS -.-> CW
    K -.-> CW
    CW --> SNS[SNS email alert]
    IAM[IAM roles] -.-> LV
    IAM -.-> LS
    IAM -.-> SF
```

| Service | Role | Alternatives | Cost note |
|---|---|---|---|
| S3 | Durable lake storage | ADLS, GCS, MinIO | Very small at this size |
| Lambda | Short event-driven checks and writes (not heavy transforms) | Fargate, Glue, Step Functions tasks | Small at this size |
| Kinesis Data Streams | Ordered, replayable event stream | Kafka/MSK, SQS, Data Firehose | **Billed per stream-hour and data; no free allowance. Create, demo, delete** |
| IAM | Identity and least privilege | n/a | No charge |
| CloudWatch | Logs, metrics, alarms | Datadog, Grafana | Set log retention to 7 days |
| SQS and SNS | Dead letters and alerts | EventBridge | Small |

- Infrastructure is defined with Terraform so it can be destroyed after each session.
- S3: block public access, default encryption, versioning on Bronze, lifecycle expiry.
- Partition key for Kinesis: the claim key, which keeps one claim's events in order within a shard.
- Pricing and free-plan terms change. Check the AWS pricing pages before Phase 8.

### Conceptual only (CONCEPT)

Production designs would add: Glue or EMR (managed Spark), Step Functions or Airflow (orchestration), private subnets and VPC endpoints, KMS customer-managed keys, Lake Formation, multiple accounts per environment, CloudTrail organisation logging and cross-region replication. None of these will be claimed as built.

## 8. Optional labs

| Lab | What you do | What it teaches | Limit |
|---|---|---|---|
| Hadoop HDFS (OPTIONAL LAB) | Single-node HDFS in WSL2; store Bronze there and read it with Spark | NameNode, DataNode, blocks, replication | One node shows no real fault tolerance |
| Databricks (OPTIONAL LAB) | Free Edition: run Silver/Gold as Delta tables and a job | Delta `MERGE`, time travel, catalog | Non-commercial, serverless only, quotas |

## 9. Architecture trade-offs

| Decision | Chosen | Alternative | Why | What we give up |
|---|---|---|---|---|
| Processing | PySpark | pandas, DuckDB, dbt only | Role alignment; scales out | Overhead and setup for this volume |
| Transform location | ETL in Spark to Gold, then load | ELT inside Snowflake | Works offline; portable | Less Snowflake-native practice, addressed by an ELT exercise in Phase 7 |
| Table format | Parquet | Delta, Iceberg | Learn fundamentals first | Atomic updates |
| Orchestration | Python CLI plus run table | Airflow, Dagster | Fewer moving parts | No scheduler UI or backfill tooling |
| Ingestion | Batch first, streaming for status events | Streaming everything | Cost and simplicity match the need | Claims are not real time |
| Model | Star schema | Data Vault, one wide table | Understandable BI model | Less flexible for many new sources |
| Change capture | Watermark | Log-based CDC (Debezium) | Simple | Misses hard deletes |
| API | REST | GraphQL | Simple and cacheable | Some over-fetching |
| Deployment | Static demo plus optional small API | Kubernetes | Near-zero cost | Not production-like operations |

## 10. Security

Designed as if the data were sensitive, without claiming compliance.

| Area | Local (LOCAL) | Cloud (CLOUD) | Production (CONCEPT) |
|---|---|---|---|
| Identity | Demo users with JWT, hashed passwords | IAM roles; Snowflake roles | SSO and MFA |
| Authorisation | API role checks | Least-privilege policies, Snowflake RBAC | Attribute-based, reviewed quarterly |
| Masking | API masks identifiers by role | Snowflake masked views (dynamic masking needs Enterprise edition) | Tokenisation |
| Encryption | Device disk encryption | S3 and Snowflake encryption at rest; TLS | Customer-managed keys |
| Secrets | `.env`, ignored by Git | No long-lived keys in code; Lambda roles | Secrets Manager with rotation |
| Audit | Access log with user and resource | CloudTrail, Snowflake access history | Central tamper-resistant logs |

| Role | Aggregates | Claim detail | Patient identifiers | Pipeline operations |
|---|---|---|---|---|
| Executive | All | No | No | No |
| Analyst | All | All, masked | Masked | No |
| Billing operations | Own facility | Own facility | Own facility | No |
| Data engineer | All | Masked | Masked | Yes |
| Public demo | Precomputed only | Sample only | Synthetic, masked | Read-only snapshot |

Never log patient fields, even synthetic ones: build the habit.

## 11. Monitoring

| Signal | Local | AWS | Alert when |
|---|---|---|---|
| Run success and duration | `ops.pipeline_run` | Lambda Errors, Duration | Any failure |
| Freshness | Latest successful batch time | Custom metric | No Gold by 06:00 |
| Volume | Rows per batch | Custom metric | Differs more than 30% from the 7-run average |
| Quality | Failed rule counts | Custom metric | Critical failure, or quarantine above 2% |
| Stream lag | Event time versus processed time | `IteratorAge` | Above 2 minutes |
| Dead letters | Folder count | SQS queue depth | Above 0 |
| Spend | n/a | AWS Budgets | At 5, 15 and 25 USD |

Logs are structured JSON with a `run_id` that follows a batch through every step. Budgets alert; they do not stop spending.

## 12. Failure handling and recovery

| Failure | Detect | Recover |
|---|---|---|
| File missing | Freshness check | Alert; run again on arrival |
| File delivered twice | Checksum in `ops` | Skip |
| Malformed file or changed schema | Schema contract check | Quarantine whole file; fix mapping; replay |
| Bad rows | Quality rules | Quarantine rows; correct at source; reload |
| Job crashes mid-write | Run marked failed or stale | Temporary output discarded; rerun |
| Bad logic published | Reconciliation or user report | Fix code, rebuild from Bronze, republish |
| Stream consumer fails | Errors, `IteratorAge` | Retry, bisect batch, dead letter, redrive |
| Kinesis retention exceeded | Lag alarm | Producer replays from its source files (default retention is 24 h) |
| Database lost | Health check | Restore dump; Gold mart reloads from Parquet |
| Accidental S3 delete | Missing data | Restore prior version |
| Snowflake load fails | Load history, reconciliation | Fix and rerun; `MERGE` keeps it idempotent |

```mermaid
stateDiagram-v2
    [*] --> Received
    Received --> Running
    Running --> Validating
    Validating --> Published: checks pass
    Validating --> Failed: checks fail
    Running --> Failed: error
    Failed --> Running: retry or replay
    Published --> [*]
```

## 13. Shareable deployment (lightweight)

```mermaid
flowchart LR
    R[GitHub repo] --> CI[GitHub Actions]
    CI --> ST[Static React site<br/>snapshot mode]
    CI -.->|optional| API[FastAPI on a free web host]
    API -.-> DB[(Hosted PostgreSQL<br/>free tier)]
```

1. **Default:** the React app reads pre-exported synthetic JSON. No server, no database, no secrets, nothing to keep awake. The page states it is a static snapshot.
2. **Optional live mode:** FastAPI on a free host such as Render with a free PostgreSQL such as Neon. Expect cold starts and limits.
3. **Also share:** the repository, a short recorded walkthrough, and evidence of cloud runs. Do not leave AWS or Snowflake running for the demo.
