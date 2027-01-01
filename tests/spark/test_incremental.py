"""Incremental Delta processing must give the same Silver as a full rebuild."""

import csv

import pytest

pytest.importorskip("delta")

from mednova.generator import generate  # noqa: E402
from mednova.generator.delta import generate_delta  # noqa: E402
from mednova.pipeline import incremental  # noqa: E402
from mednova.pipeline.run import fingerprint, run_pipeline  # noqa: E402

pytestmark = pytest.mark.spark
TABLES = ("claim", "claim_line", "claim_event")


def assert_same_as_full_rebuild(spark, incremental_lake, full_lake):
    # Ingestion timestamps necessarily differ between two separate lakes.
    ours = fingerprint(spark, incremental_lake / "silver", "delta", ignore=("_ingested_at",))
    theirs = fingerprint(spark, full_lake / "silver", ignore=("_ingested_at",))
    for table in TABLES:
        assert ours[table] == theirs[table], table

    def rejected(lake, fmt, name):
        frame = spark.read.format(fmt).load(str(lake / "quarantine" / name))
        rows = frame.where("dataset = 'claim'").select("record_key", "raw_record").collect()
        return sorted((r.record_key, r.raw_record) for r in rows)

    for name in ("record", "duplicate"):
        assert rejected(incremental_lake, "delta", name) == rejected(full_lake, "parquet", name)


@pytest.fixture
def deliveries(tmp_path, config):
    base, delta = tmp_path / "base", tmp_path / "delta"
    generate(config, base)
    generate_delta(config, delta)
    return base, delta, tmp_path / "inc", tmp_path / "full"


def test_incremental_matches_full_rebuild(spark, deliveries):
    base, delta, inc, full = deliveries
    incremental.apply(spark, base, inc)
    run_pipeline(spark, base, full)
    assert_same_as_full_rebuild(spark, inc, full)

    result = incremental.apply(spark, delta, inc)
    run_pipeline(spark, delta, full)
    assert_same_as_full_rebuild(spark, inc, full)

    assert result["reprocessed"] == "affected claims only"
    assert result["merge"]["claim"]["numTargetRowsInserted"] > 0
    assert result["affected_claim_numbers"] < 300  # of about 1,000

    again = incremental.apply(spark, delta, inc)
    assert again["note"] == "nothing to process"


def test_a_conflicting_resend_removes_the_claim(spark, deliveries):
    base, delta, inc, full = deliveries
    incremental.apply(spark, base, inc)
    run_pipeline(spark, base, full)
    # Resend one accepted claim with the same key and version but different content.
    with (base / "claims" / "HSP01" / "claims.csv").open(encoding="utf-8", newline="") as handle:
        accepted = spark.read.format("delta").load(str(inc / "silver" / "claim"))
        keys = {
            r.claim_number
            for r in accepted.where(
                "facility_code = 'HSP01' AND is_latest_version AND claim_version = 1"
            ).collect()
        }
        victim = next(r for r in csv.DictReader(handle) if r["claim_number"] in keys)
    victim["diagnosis_code"] = (
        "SYN-DX-001" if victim["diagnosis_code"] != "SYN-DX-001" else "SYN-DX-002"
    )
    with (delta / "claims" / "HSP01" / "claims.csv").open(
        "a", encoding="utf-8", newline=""
    ) as handle:
        csv.DictWriter(handle, list(victim), lineterminator="\n").writerow(victim)

    result = incremental.apply(spark, delta, inc)
    run_pipeline(spark, delta, full)

    assert result["merge"]["claim"]["numTargetRowsDeleted"] == 1
    assert_same_as_full_rebuild(spark, inc, full)


def test_failure_between_table_commits_recovers_on_rerun(spark, deliveries, monkeypatch):
    base, delta, inc, full = deliveries
    incremental.apply(spark, base, inc)
    run_pipeline(spark, base, full)
    real_merge = incremental.merge

    def fail_on_lines(spark_, new, path, *args):
        if path.name == "claim_line":
            raise RuntimeError("injected failure after the claim table committed")
        return real_merge(spark_, new, path, *args)

    monkeypatch.setattr(incremental, "merge", fail_on_lines)
    with pytest.raises(RuntimeError, match="injected"):
        incremental.apply(spark, delta, inc)
    monkeypatch.setattr(incremental, "merge", real_merge)

    result = incremental.apply(spark, delta, inc)
    run_pipeline(spark, delta, full)

    assert result["bronze"]["files_new"] == 0  # Bronze was already stored
    assert result["bronze"]["files_pending"] > 0
    assert_same_as_full_rebuild(spark, inc, full)
