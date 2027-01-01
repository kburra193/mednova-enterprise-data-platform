"""Gold results checked against figures computed independently from the source files."""

import json
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from mednova import dashboard  # noqa: E402
from mednova.pipeline import gold  # noqa: E402
from mednova.pipeline.export import export  # noqa: E402
from mednova.pipeline.query import load_queries  # noqa: E402
from mednova.pipeline.run import fingerprint, run_pipeline  # noqa: E402
from mednova.validation import read_claims, read_manifest  # noqa: E402

pytestmark = pytest.mark.spark


def expected_from_source(root):
    """Latest valid version per claim, computed in plain Python with the answer key."""
    headers, _ = read_claims(root)
    rejected_types = {
        "missing_patient_id",
        "conflicting_duplicate",
        "negative_charge",
        "total_mismatch",
        "date_order",
        "unknown_payer",
    }
    rejected = {tuple(key) for kind, *key in read_manifest(root) if kind in rejected_types}
    valid = {key: rows[0] for key, rows in headers.items() if key not in rejected}
    latest = {}
    for (facility, number, version), row in sorted(valid.items()):
        latest[facility, number] = row
    first = [row for (_, _, version), row in valid.items() if version == 1]
    return {
        "claims": len(latest),
        "billed": sum(Decimal(r["total_charge"]) for r in latest.values()),
        "paid": sum(Decimal(r["paid_amount"] or 0) for r in latest.values()),
        "first_denials": sum(r["status"] == "DENIED" for r in first),
        "first_decided": sum(r["status"] != "PENDING" for r in first),
    }


@pytest.fixture(scope="module")
def built(spark, defective, tmp_path_factory):
    lake = tmp_path_factory.mktemp("gold_lake")
    run_pipeline(spark, defective[0], lake)
    return lake, gold.build_gold(spark, lake)


def test_integrity_and_finances_pass(built):
    result = built[1]
    assert gold.failures(result["integrity"], result["finances"]) == []
    # The only unknown members are the injected unknown procedure codes.
    assert result["integrity"]["unknown_member_rows"]["fact_claim_line.procedure_sk"] > 0


def test_kpis_match_an_independent_calculation(spark, defective, built):
    gold.register_gold(spark, built[0])
    actual = spark.sql(load_queries(gold.ANALYTICS)["kpi_summary"]).first()
    expected = expected_from_source(defective[0])
    assert actual.claims == expected["claims"]
    assert actual.billed == expected["billed"]
    assert actual.paid == expected["paid"]
    rate = expected["first_denials"] / expected["first_decided"]
    assert float(actual.first_pass_denial_rate) == pytest.approx(rate, abs=0.00006)


def test_latest_version_is_selected(spark, built):
    gold.register_gold(spark, built[0])
    corrected = spark.sql("SELECT COUNT(*) FROM fact_claim WHERE claim_version = 2").first()[0]
    assert corrected > 0


def test_every_analytics_query_returns_rows(spark, built):
    gold.register_gold(spark, built[0])
    for name, sql in load_queries(gold.ANALYTICS).items():
        assert spark.sql(sql).count() > 0, name


def test_export_is_valid_and_repeatable(spark, built, tmp_path):
    export(spark, built[0], tmp_path / "a")
    export(spark, built[0], tmp_path / "b")
    for name in ("business_metrics", "data_quality"):
        first = (tmp_path / "a" / f"{name}.json").read_text(encoding="utf-8")
        assert first == (tmp_path / "b" / f"{name}.json").read_text(encoding="utf-8")
        dashboard.validate(name, json.loads(first))


def test_a_broken_relationship_blocks_publishing(spark, built, monkeypatch):
    before = fingerprint(spark, built[0] / "gold")
    broken = dict(gold.RELATIONSHIPS)
    broken["fact_claim"] = {"patient_sk": ("dim_payer", "payer_sk")}
    monkeypatch.setattr(gold, "RELATIONSHIPS", broken)
    with pytest.raises(gold.GoldCheckError, match="orphan keys"):
        gold.build_gold(spark, built[0])
    assert fingerprint(spark, built[0] / "gold") == before
