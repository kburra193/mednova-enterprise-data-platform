# 12. Production architecture (proposed, not deployed)

**Label: CONCEPT.** Nothing on this page has been built or run. All measurements in this project come from Spark in local mode on a single machine. There has been no multi-node cluster and no object storage.

```mermaid
flowchart LR
    SRC[Hospital feeds] --> S3L[(S3 landing)]
    ORCH[Orchestrator<br/>Airflow or Step Functions] --> ING
    S3L --> ING[Spark ingest job]
    subgraph CL[Distributed Spark cluster: EMR, Glue or Databricks]
      ING --> B[(Bronze)]
      B --> SL[Incremental Silver]
      SL --> S[(Silver Delta tables)]
      S --> GD[Gold]
    end
    B -.- S3[(S3 storage)]
    S -.- S3
    GD --> WH[(Warehouse or SQL endpoint)]
    CL --> OBS[Metrics, logs and alerts]
    ORCH --> OBS
```

## What changes from the local version

| Concern | Today (tested) | Proposed | What must be proven first |
|---|---|---|---|
| Compute | One machine, local mode | Driver plus autoscaling workers | Skew, shuffle over the network, executor loss |
| Storage | Local disk | S3 | Commit safety on object storage, request costs, small files |
| Concurrent writers | OS file lock | Orchestrator concurrency limit plus table-format conflict detection | Delta on S3 needs the correct commit configuration when several clusters write |
| Scheduling | Manual commands, CI | Orchestrator with retries, dependencies, backfill | Idempotent tasks (the base exists) |
| Atomicity | Per table | Same, plus a published "batch version" that readers follow | Readers never mix batches |
| Security | None needed for synthetic files | IAM roles, KMS, private networking, table permissions | Least-privilege review |
| Monitoring | JSON run logs and a check script | Central metrics, alerting, data quality history | Alerts reach a person |
| Maintenance | None | `OPTIMIZE`, `VACUUM`, retention | Effect on time travel and readers |

## Orchestration sketch

`detect files -> ingest Bronze -> Silver (incremental) -> reconcile -> Gold -> publish -> notify`

Each step is safe to retry. A failure stops downstream steps and leaves the previous published version in place. Only one run per table set may be active.

## Why these are not built now

They need paid services, and the local pipeline already exercises the logic that must be correct first.
