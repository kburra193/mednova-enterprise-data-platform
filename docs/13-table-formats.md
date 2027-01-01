# 13. Parquet, Delta Lake or Iceberg

| Question | Plain Parquet | Delta Lake | Apache Iceberg |
|---|---|---|---|
| What it is | A columnar file format | Parquet plus a transaction log | Parquet plus snapshot and manifest metadata |
| Atomic change to one table | No | Yes | Yes |
| Transaction across several tables | No | **No** | Catalog dependent; not used here |
| Update, delete, merge | Rewrite files yourself | `MERGE`, `DELETE`, `UPDATE` | `MERGE`, `DELETE`, `UPDATE` |
| Time travel | No | Yes | Yes |
| Partition changes | Rewrite | Rewrite (clustering is an option) | Partition evolution is built in |
| Runtime used here (Spark 4.3) | Built in | `delta-spark` 4.5.0 | No 4.3 runtime found on 31 December 2026 |

## Decision

- **Delta Lake** for incremental Silver: it supports the Spark version in use.
- **Parquet** stays for the full rebuild, which also serves as an independent check of the incremental result.
- **Iceberg** is not implemented. It is a strong choice where several engines share tables; re-check runtime support before choosing.

## What was tested, and what was not

| Tested | Not tested |
|---|---|
| Incremental result equals a full rebuild | Two processes writing one Delta table at once |
| A record that becomes invalid is removed by `MERGE` | Isolation for a reader during a multi-table run |
| A failure between two table commits recovers on rerun | Object storage commit behaviour |
| A second run on the same lake is refused by the file lock | `VACUUM`, `OPTIMIZE`, time travel, schema evolution |

Because commits are per table, a reader could see new `claim` rows before matching `claim_line` rows. The processed-file record is written last, so a rerun completes the set, but this is **recovery, not a multi-table transaction**.
