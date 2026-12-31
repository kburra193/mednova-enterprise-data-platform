# 10. Milestone 2: Spark Bronze and Silver

## What it does

```mermaid
flowchart LR
    F[CSV and JSON files] --> H{Headers match<br/>the contract?}
    H -->|no| STOP[Run fails,<br/>nothing written]
    H -->|yes| B[(Bronze<br/>original text + metadata)]
    B --> P[Parse with explicit schemas<br/>map to one layout]
    P --> C[Type, validate,<br/>deduplicate, version]
    C --> ST[(Staging)]
    C --> Q[(Quarantine and<br/>duplicate audit)]
    ST --> R{Counts and<br/>amounts balance?}
    R -->|yes| S[(Silver)]
    R -->|no| KEEP[Previous Silver stays]
```

## Run it

Needs Java 17+ and the `spark` extra (Linux, Codespaces or CI; see the [setup guide](07-setup-guide.md)).

```bash
python -m mednova.generator
python -m mednova.pipeline            # writes ./lake
python -m mednova.pipeline.verify     # compares results with the injected defects
python -m mednova.pipeline.query      # Spark SQL examples
```

```text
lake/
  bronze/records/file_id=<id>/     one folder per delivered file, never rewritten
  silver/claim/service_month=YYYY-MM/
  silver/claim_line/service_month=YYYY-MM/
  silver/claim_event/event_month=YYYY-MM/
  silver/<reference table>/
  quarantine/record/               rejected records with reason codes
  quarantine/duplicate/            dropped copies, kept for audit
  _runs/<run_id>.json              run log
```

## Results on the default dataset

From [CI run 53057780111](https://github.com/kburra193/mednova-enterprise-data-platform/actions/runs/53057780111) (Spark 4.3.0, Java 17, GitHub-hosted Linux runner).

| Dataset | Input | Accepted | Duplicate | Quarantined | Orphan |
|---|---|---|---|---|---|
| Claim records | 17,561 | 17,000 | 136 | 425 | 0 |
| Claim lines | 88,146 | 85,359 | 612 | 2,175 | 0 |
| Status events | 48,318 | 48,318 | 0 | 0 | 0 |
| Reference rows | 14,323 | 14,323 | 0 | 0 | 0 |

**Read the 17,000 carefully.** It counts accepted claim *versions*, not claims. There are 17,374 versions, and 374 claim keys were quarantined, which by coincidence equals the number of adjustments. Silver holds 16,626 distinct claims plus 374 second versions.

Claim records quarantined by reason: DQ-01 68, DQ-02 102 (51 keys, two copies each), DQ-03 51, DQ-05 85, DQ-06 68, DQ-07 51.

A rerun added 0 files, skipped 16, and produced identical counts and table fingerprints. That run took about 25 seconds for the first pass and 24 for the second. These are single observations on a shared runner, not a benchmark.

## Counting rules

`input = accepted + duplicate + quarantined + orphan`, checked for every dataset before publishing.

| Case | Rule |
|---|---|
| Identical copies of a valid record | 1 accepted, the rest duplicate |
| Same key and version, different content | **Every** copy quarantined: choosing one would be a guess |
| Copies of an invalid record | All quarantined, none counted as duplicate |
| Claim lines | Follow their claim; counted per line occurrence, including resent ones |
| Lines with no claim header | Orphan, also written to quarantine |
| Claim input unit | One CSV row or one JSON document. Header lines are not records |
| Money check | Total of accepted claim charges equals total of Silver line charges (tolerance 0.01 per claim) |

## Reason codes

| Code | Meaning | Action |
|---|---|---|
| DQ-00 | Record cannot be parsed | Quarantine |
| DQ-01 | Required field missing | Quarantine |
| DQ-02 | Conflicting duplicate, or repeated line number | Quarantine |
| DQ-03 | Negative amount or units not above zero | Quarantine |
| DQ-04 | Unknown procedure or diagnosis code | Keep, `has_unknown_code` |
| DQ-05 | Header total differs from line total | Quarantine |
| DQ-06 | Dates out of order | Quarantine |
| DQ-07 | Unknown payer or facility, or wrong facility folder | Quarantine |
| DQ-09 | Paid more than allowed | Keep, `paid_exceeds_allowed` |
| DQ-11 | Value present but of the wrong type or not allowed | Quarantine |
| DQ-12 | Orphan claim line | Quarantine |

## Versions

All valid versions are kept. `is_latest_version` marks the highest valid one, so reports filter on it. If a newer version was quarantined, the older one is still "latest" and also carries `has_newer_quarantined_version`, so the gap is visible.

## Safe reruns

1. A file's id is a hash of its path and content. A file already in Bronze is skipped, so its original ingestion time survives.
2. A half-written Bronze folder has no `_SUCCESS` marker and is written again.
3. Silver is rebuilt from all of Bronze, so it depends only on what has been received.
4. The copy that wins deduplication is chosen by a fixed order, not by chance.
5. Silver is written to staging and swapped in only after reconciliation.

## Code walkthrough

| Spark operation | Where | Purpose | Alternative |
|---|---|---|---|
| `read.text` | `bronze.py` | Keep each line exactly as received | `read.csv` / `read.json`, which parse and can lose detail |
| `lit` columns | `bronze.py` | Attach source, hash, run and time | `input_file_name()` / `_metadata` column |
| `write.mode("overwrite").parquet` | `bronze.py` | Store one delivered file in its own folder | Delta Lake append |
| `from_csv`, `from_json` | `silver.py` | Parse text with a declared schema | Schema inference |
| `transform` | `silver.py` | Rename or cast every element of the lines array | `explode`, change, `groupBy` back (shuffles) |
| `groupBy` + `collect_list` + `array_distinct` | `normalise_claims` | Gather CSV lines under their claim and drop resent lines | Keep two tables and join later |
| `join` (left) | `normalise_claims` | Attach lines even when a claim has none | Inner join, which would hide claims without lines |
| `unionByName` | `silver.py` | Combine layouts by column name | `union`, which matches by position and can silently mix columns |
| `try_cast` | `classify_claims` | Turn bad text into null instead of crashing the job | `cast`, which raises an error in ANSI mode |
| `aggregate`, `exists` | `classify_claims` | Sum or test array elements inside one row | `explode` and aggregate |
| `sha2(to_json(struct(...)))` | `classify_claims` | Fingerprint a record's business content | Compare every column |
| Window `collect_set` / `row_number` | `classify_claims` | Find conflicts and number the copies | `dropDuplicates`, which keeps an arbitrary row and reports nothing |
| `array_compact(array(when...))` | `_reasons` | Record every broken rule, not just the first | One filter per rule |
| `persist` / `clearCache` | `run.py` | Reuse a computed result across several actions | Recompute, or write an intermediate table |
| `explode` | `silver_lines` | One row per claim line | Keep lines nested |
| `left_anti` join | `orphan_lines` | Lines with no matching header | `NOT EXISTS` in SQL |
| `repartition(col)` + `partitionBy` | `run.py` | One file per month folder | No repartition (many small files); `coalesce` |
| `xxhash64` + `sum` | `fingerprint` | Order-independent checksum to compare runs | `exceptAll` between two copies |

## Spark concepts in this code

**Transformations and actions.** `select`, `where`, `join` and `withColumn` are transformations: they describe work. `count`, `collect` and `write` are actions: they make Spark do it.

**Lazy evaluation.** Because nothing runs until an action, Spark can see the whole plan and, for example, read only the columns it needs. A side effect: stage timings in the run log belong to the actions, not to the lines that define the transformations.

**Caching.** `classified` is used for counts, Silver, quarantine and lines. Without `persist`, each action would recompute it from Bronze.

**Shuffles.** `groupBy`, window functions, most joins and `repartition` move rows between tasks so matching keys meet. Shuffles cost disk and network, and uneven keys (skew) make one task slow. Shuffle partitions are set to 8 instead of 200 because the data is small. Small reference lists are passed as literal values, avoiding a join.

**Partitioning.** Silver is partitioned by month because reports filter by date, so Spark can skip folders. Partitioning by claim number would create thousands of tiny files. With three months of data the benefit is illustrative.

**Schema enforcement.** Three layers: exact CSV headers checked before writing; declared parse schemas with a corrupt-record column; and `try_cast` with reason code DQ-11. Plain Parquet does not stop a later job writing a different schema; Delta Lake or Iceberg would.

## Trade-offs

| Decision | Benefit | Cost |
|---|---|---|
| Bronze as text in Parquet | Exact original, even when broken | Parse later |
| Full Silver rebuild | Simple and repeatable | Time grows with history; incremental `MERGE` needs Delta or Iceberg |
| Quarantine whole claim for one bad line | Totals stay consistent | Good lines wait too |
| Reference data: latest file wins | Handles normal updates | No history (SCD2 comes with Gold) |
| File-level identity | Cheap and clear | A one-byte change stores the whole file again |
| Two renames to publish | No half-written tables | Not atomic; a crash between them needs a rerun |
| JSON run log files | No database needed | No querying or alerting |

## Differences from the Phase 0 design

The run log and processed-file record are files, not a PostgreSQL `ops` schema. Bronze is partitioned by file id rather than ingest date.

## Limitations

- Local filesystem only; one run at a time. Nothing stops two concurrent runs.
- CSV values containing line breaks are not supported.
- New, unexpected JSON fields are ignored in Silver (they remain in Bronze).
- A wrong header fails the whole run instead of quarantining one file.
- Reusing a lake for a different seed makes claim numbers collide and quarantines them as conflicts. Use a new `--lake`.
- The ground-truth check only covers defects the generator knows how to create.
- No performance or scale testing. Spark has not run on the development laptop.
- No Gold, API or UI yet.
