"""End-to-end tests of Bronze and Silver on a small dataset."""

import csv
import shutil
from dataclasses import replace

import pytest

pytest.importorskip("pyspark")

from mednova.generator import generate  # noqa: E402
from mednova.pipeline import run as pipeline  # noqa: E402
from mednova.pipeline.query import load_queries, register_views  # noqa: E402
from mednova.pipeline.reconcile import ReconciliationError  # noqa: E402
from mednova.pipeline.verify import compare  # noqa: E402

pytestmark = pytest.mark.spark


def read(spark, lake, path):
    return spark.read.parquet(str(lake / path))


@pytest.fixture(scope="module")
def first_run(spark, defective, tmp_path_factory):
    lake = tmp_path_factory.mktemp("lake")
    return lake, pipeline.run_pipeline(spark, defective[0], lake)


def test_every_record_has_exactly_one_outcome(first_run):
    counts = first_run[1]["counts"]
    assert set(counts) == {"reference", "claim", "claim_line", "claim_event"}
    assert all(row["balanced"] for row in counts.values())


def test_results_match_the_injected_defects(spark, defective, first_run):
    for name, (expected, missed, unexpected) in compare(spark, defective[0], first_run[0]).items():
        assert expected > 0, name
        assert (missed, unexpected) == (0, 0), name


def test_bronze_keeps_the_original_text(spark, defective, first_run):
    stored = read(spark, first_run[0], "bronze/records")
    path = defective[0] / "claims" / "HSP04" / "claims.ndjson"
    originals = sorted(path.read_text(encoding="utf-8").splitlines())
    kept = stored.where("source_file = 'claims/HSP04/claims.ndjson'")
    assert sorted(r.raw_record for r in kept.collect()) == originals
    assert kept.where("ingested_at IS NULL OR source_sha256 IS NULL").count() == 0


def test_silver_is_typed_unique_and_partitioned(spark, first_run):
    lake = first_run[0]
    claim = read(spark, lake, "silver/claim")
    types = dict(claim.dtypes)
    assert types["total_charge"] == "decimal(12,2)"
    assert types["service_date"] == "date"
    assert (
        claim.count()
        == claim.select("facility_code", "claim_number", "claim_version").distinct().count()
    )
    assert list((lake / "silver" / "claim").glob("service_month=*"))


def test_each_claim_has_one_latest_version(spark, first_run):
    claim = read(spark, first_run[0], "silver/claim")
    latest = claim.where("is_latest_version").groupBy("facility_code", "claim_number").count()
    assert latest.where("count <> 1").count() == 0
    assert claim.where("claim_version = 2").count() > 0
    assert claim.where("claim_version = 2 AND NOT is_latest_version").count() == 0


def test_rerun_changes_nothing(spark, defective, first_run):
    lake, first = first_run
    second = pipeline.run_pipeline(spark, defective[0], lake)
    assert second["bronze"]["files_new"] == 0
    assert second["bronze"]["records_total"] == first["bronze"]["records_total"]
    assert second["counts"] == first["counts"]
    assert second["fingerprint"] == first["fingerprint"]


def test_sql_examples_return_rows(spark, first_run):
    register_views(spark, first_run[0])
    for name, query in load_queries().items():
        assert spark.sql(query).count() > 0, name


@pytest.fixture
def small(tmp_path, config):
    """A fresh clean dataset that a test may damage."""
    source = tmp_path / "raw"
    generate(replace(config, claims=200, defect_rates={}), source)
    return source, tmp_path / "lake"


def test_resent_records_in_a_new_file_do_not_change_claims(spark, small):
    source, lake = small
    first = pipeline.run_pipeline(spark, source, lake)
    path = source / "claims" / "HSP01" / "claims.csv"
    header, *rows = path.read_text(encoding="utf-8").splitlines()
    path.write_text("\n".join([header, *reversed(rows)]) + "\n", encoding="utf-8", newline="\n")

    second = pipeline.run_pipeline(spark, source, lake)

    assert second["bronze"]["files_new"] == 1
    assert second["counts"]["claim"]["duplicate"] == len(rows)
    for table in ("claim", "claim_line", "claim_event"):
        assert second["fingerprint"][table] == first["fingerprint"][table]


def test_bad_values_orphans_and_quarantined_versions(spark, small):
    source, lake = small
    folder = source / "claims" / "HSP01"
    with (folder / "claims.csv").open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    bad_date, superseded = [r for r in rows if r["claim_version"] == "1"][:2]
    bad_date["service_date"] = "not-a-date"
    newer = {**superseded, "claim_version": "9", "payer_id": "SYN-PAY-99"}
    with (folder / "claims.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows([*rows, newer])
        handle.write("too,few,columns\n")
    with (folder / "claim_lines.csv").open("a", encoding="utf-8", newline="") as handle:
        handle.write("HSP01,SYN-CLM-9999999,1,1,SYN-PR-001,1,10.00\n")

    result = pipeline.run_pipeline(spark, source, lake)

    quarantine = read(spark, lake, "quarantine/record")
    reasons = {(r.record_key, code) for r in quarantine.collect() for code in r.reason_codes}
    assert (f"HSP01|{bad_date['claim_number']}|1", "DQ-11") in reasons
    assert ("HSP01|SYN-CLM-9999999|1", "DQ-12") in reasons
    assert any(code == "DQ-00" for _, code in reasons)
    assert result["counts"]["claim_line"]["orphan"] == 1
    flagged = read(spark, lake, "silver/claim").where("has_newer_quarantined_version").collect()
    assert [r.claim_number for r in flagged] == [superseded["claim_number"]]


def test_a_failed_run_keeps_the_previous_silver(spark, small, monkeypatch):
    source, lake = small
    first = pipeline.run_pipeline(spark, source, lake)

    def fail(_):
        raise ReconciliationError("forced failure")

    monkeypatch.setattr(pipeline, "require_balanced", fail)
    with pytest.raises(ReconciliationError):
        pipeline.run_pipeline(spark, source, lake)

    assert pipeline.fingerprint(spark, lake / "silver") == first["fingerprint"]
    assert not list((lake / "_staging").iterdir())
    logs = [p.read_text(encoding="utf-8") for p in (lake / "_runs").glob("*.json")]
    assert sum('"status": "failed"' in text for text in logs) == 1


def test_missing_source_file_stops_before_writing(spark, small):
    source, lake = small
    shutil.rmtree(source / "events")
    with pytest.raises(FileNotFoundError):
        pipeline.run_pipeline(spark, source, lake)
    assert not (lake / "bronze").exists()
