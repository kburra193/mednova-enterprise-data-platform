# 14. For Qlik developers: the same ideas in Spark

The comparisons are analogies to aid learning. The tools behave differently in detail.

| Qlik practice | Here | Where the analogy breaks |
|---|---|---|
| Extract, transform and model QVD layers | Bronze, Silver, Gold | Layers are tables shared by any engine, not files for one tool |
| Incremental load: `WHERE ModificationTime >= vLastReload` | New files are found by content hash | We detect new deliveries, not a source timestamp |
| `Concatenate` old QVD `WHERE NOT Exists(ID)` | `MERGE`: update, insert, delete by key | `MERGE` changes only affected files and commits atomically |
| Inner join with current IDs to remove deletes | Delete rows for affected claims that are no longer produced | Scoped to affected claims |
| Reload task chain in QMC or Cloud automations | Proposed orchestrator with dependencies and retries | Not built here |
| Task already running is not started twice | OS file lock on the lake | One machine only |
| Script log and document analyzer | Run log JSON, Spark task metrics, query plans | Spark plans show how work is distributed |
| Optimized QVD load | Columnar Parquet, column pruning, partition filters | Gains depend on the query's filters |
| `ApplyMap` for small lookups | Broadcast join or literal list | Spark may choose it automatically |
| Synthetic keys and circular references | Grain and bridge tables decided up front | SQL will not warn you; totals simply multiply |
| Section Access | Roles and masking (design only) | Enforced in the warehouse or catalog |
