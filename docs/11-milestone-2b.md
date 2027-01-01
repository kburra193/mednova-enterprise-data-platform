# 11. Milestone 2B: scale and production engineering

All figures come from Spark in **local mode on one machine**: a GitHub-hosted runner with 4 vCPUs and about 16 GB RAM. No cluster and no object storage were used. Raw results are in [benchmarks/results/](../benchmarks/results/), each with a link to its CI run.

## Headline

At 100x the pipeline processed **1.7 million unique claims and 15,372,723 claim, claim-line and event records** with 8 GB of driver memory, in 210 to 291 seconds depending on the runner and settings. Quarantines, duplicates and flags matched the injected defects exactly. With Spark's default 1 GB it ran out of memory.

## Scale ladder

| Scale | Records | Driver memory, shuffle partitions | Pipeline seconds | Records/s | Peak memory | Extra disk | Raw input |
|---|---|---|---|---|---|---|---|
| 1x | 154,025 | default 1 GB, 8 | 38.1, 38.4 | about 4,000 | 1.8 GB | 55 MB | 17 MB |
| 10x | 1,536,935 | default 1 GB, 8 | 67.6 | 22,700 | 2.3 GB | 0.35 GB | 169 MB |
| 10x | 1,536,935 | 8 GB, 64 | 52.4 | 29,300 | 4.3 GB | 0.39 GB | 169 MB |
| 25x | 3,841,260 | default 1 GB, 8 | **failed: out of memory** (twice) | | | | 422 MB |
| 25x | 3,841,260 | 8 GB, 8 | 84.1, 83.3 | about 45,900 | 5.8 GB | 0.9 GB | 422 MB |
| 50x | 7,686,448 | default 1 GB, 8 | **failed: out of memory** | | | | 844 MB |
| 50x | 7,686,448 | 8 GB, 64 | 102.7 | 74,800 | 7.2 GB | 1.8 GB | 844 MB |
| 100x | 15,372,723 | default 1 GB, 8 | **failed: out of memory** | | | | 1.7 GB |
| 100x | 15,372,723 | 8 GB, 64 | 290.5, 216.7 | 53,000 to 71,000 | 10.2 GB | 3.7 GB | 1.7 GB |
| 100x | 15,372,723 | 8 GB, 8 | 211.4, 210.4 | about 73,000 | 10.1 GB | 3.5 GB | 1.7 GB |

Reading it honestly:

- Small runs are dominated by Spark start-up, so 1x records per second says little.
- 10x to 100x rows come from different runner machines and mostly single runs. Treat small differences as noise.
- Identical settings differed by a third between machines, so the ladder shows orders of magnitude, not precise scaling.
- Peak memory is the sampled resident memory of the Python and Java processes together.

## What was tuned, and what the measurements said

### Driver memory: the change that mattered

In local mode the driver is also the executor. The 1 GB default failed with `java.lang.OutOfMemoryError` at 25x, 50x and 100x. Setting 8 GB fixed all three. The exact operation that exhausts the heap has not been root-caused.

### Shuffle partitions and AQE at 25x (two runs each, same machine)

| Setting | Seconds | Mean |
|---|---|---|
| 8 GB, 8 partitions | 84.1, 83.3 | **83.7** |
| 8 GB, 64 partitions | 95.9, 96.7 | 96.3 |
| 8 GB, 64 partitions, AQE off | 94.2, 95.6 | 94.9 |

**More partitions made it about 15% slower.** With 4 cores and no disk spill, 64 partitions added scheduling work (4,044 tasks against 740) without relieving any pressure. Turning Adaptive Query Execution off made no measurable difference here.

### The same comparison at 100x, on one machine

| Setting | Seconds | Tasks |
|---|---|---|
| 8 GB, 8 partitions (two runs) | 211.4, 210.4 | 773 |
| 8 GB, 64 partitions (one run) | 216.7 | 4,077 |

The difference is about 3%, too small to call from one run. So the 15% penalty for 64 partitions seen at 25x does not clearly carry over to 100x. Neither setting spilled to disk.

**Runner variance is large.** The 64-partition configuration took 290.5 s in one run and 216.7 s in another, on different machines. Only compare timings taken in the same job.

### Broadcast join (same query, same rows, median of five)

| Scale | Broadcast hash join | Sort-merge join (broadcast disabled) |
|---|---|---|
| 10x | 0.243 s | 0.253 s |
| 50x | 0.251 s | 0.341 s |
| 100x | 0.674 s | 1.005 s |

The plan shows why: sort-merge needs 3 exchanges (shuffles), broadcast needs 1 plus a broadcast of the 12-row payer table. Spark already chooses broadcast by default, so this shows what that default saves; it is not an optimisation we added.

### Partition pruning

At 100x, filtering on the partition column took 0.160 s and filtering the same rows by date took 0.148 s. The plan confirms the partition filter is applied, but **no speed benefit was measured**: there are only three monthly partitions and Parquet already skips data using column statistics.

### Classification plan

`classify_claims` contains 3 exchanges, 2 window operators and 1 sort-merge join. The windows that find duplicates and conflicts are the natural next target.

### One code fix for scale

The pipeline had been collecting every reference id, including 1.2 million patient ids at 100x, to the driver. It now collects only the four small rule lists. This was fixed by inspection; its effect was not measured on its own.

## Incremental processing (Delta Lake)

A delivery of about 1% new claims, plus corrections and resends, all recent.

| Scale | Initial load | Incremental delivery | Full rebuild of the same data | Same result? |
|---|---|---|---|---|
| 10x | 72.2 s | 71.2 s | 52.2 s | Yes |
| 50x | 124.8 s | 85.7 s | 97.5 s | Yes |
| 100x | 335.8 s | **177.3 s** | 275.5 s | Yes |

"Same result" means identical row counts and checksums for `claim`, `claim_line` and `claim_event` (ingestion timestamps excluded).

- **Incremental is slower at 10x**, about even at 50x and 36% faster at 100x. It has fixed overhead: a ledger, merges and several commits.
- At 100x it reprocessed 17,181 affected claim numbers out of about 1.7 million.
- The Delta lake took 1,038 MB against 545 MB for the Parquet lake, because of the ledger and old file versions. No `VACUUM` is run.
- Each comparison is a single run.

### How it works

```mermaid
flowchart LR
    D[New delivery] --> B[(Bronze Delta)]
    B --> L[(Parsed ledger)]
    L --> A[Affected claim numbers]
    A --> R[Reapply the same rules<br/>to all their records]
    R --> M[MERGE: insert, update, delete]
    M --> P[Mark files processed, last]
```

## Reliability

| Risk | Protection | Tested by |
|---|---|---|
| Two runs at once | Operating system file lock | Unit test |
| Crash between table commits | Files marked processed last; merges repeatable | Injected failure, then compared with a full rebuild |
| A claim becomes invalid later | `MERGE` deletes it | Conflicting resend test |
| Same delivery twice | Nothing to process | Test |
| Bad run in the full pipeline | Staging and reconciliation before publish | Test |
| Silent data problems | `python -m mednova.pipeline.monitor`: failed run, quarantine above 2%, volume change above 30% | Unit test |

On the default data the quarantine rate is about 2.4%, so the monitor raises that alert. Nothing sends notifications.

## Resource control

Before each benchmark step the harness estimates disk and time from the previous step and stops if they would not fit. Its estimates were very conservative (19.5 GB of disk predicted for 100x against 3.7 GB used). It does not estimate memory, which is what actually failed. Large runs never happen in ordinary CI and never on the development laptop.

## Decisions in plain words

| Decision | Why | Alternative |
|---|---|---|
| Generate in batches of 17,000 | Memory stays flat (380 MB at 100x) | One big list, which grows with size |
| Batch 0 keeps the old seeds | 1x data is byte-identical to earlier milestones | Regenerate and lose comparability |
| Benchmark on GitHub runners | Free, repeatable, more resources than the laptop | Laptop (14 GB free disk), paid cluster |
| Delta Lake | Supports Spark 4.3 and offers `MERGE` | Partition overwrite on Parquet; [Iceberg](13-table-formats.md) |
| Keep the full Parquet rebuild | Independent check of the incremental result | Trust the incremental path |
| Merge by affected claim | Corrections can change any earlier verdict | Append only, which leaves stale rows |

## Limitations and remaining risks

- One machine. Nothing here shows multi-node behaviour.
- No transaction spans several tables; a reader could see a partly updated set during a run.
- A CSV header and its lines must arrive in the same delivery.
- A change to facility, payer or code lists reprocesses everything.
- Concurrent writes to one Delta table were not tested.
- The synthetic data is evenly spread. Real data is skewed, which this does not exercise.
- The lock and recovery behaviour were not tested on object storage.
- The 100x failure at default memory means settings must be chosen per environment.

Related: [production design (proposed)](12-production-architecture.md), [table formats](13-table-formats.md), [Qlik comparison](14-qlik-comparison.md).
