"""Pipeline logic that does not need Spark."""

import shutil

import pytest

from mednova.pipeline.files import SchemaMismatchError, discover
from mednova.pipeline.query import load_queries
from mednova.pipeline.reconcile import ReconciliationError, check, require_balanced


@pytest.fixture
def source(tmp_path, clean):
    shutil.copytree(clean[0], tmp_path / "raw")
    return tmp_path / "raw"


def test_discovers_every_source_file_but_not_the_answer_key(source):
    files = discover(source)
    assert len(files) == 16
    assert not any("manifest" in f.relative for f in files)
    assert {f.dataset for f in files} >= {"claims_csv", "claim_lines_csv", "claims_json", "events"}


def test_record_counts_match_the_generator(source, clean):
    for item in discover(source):
        assert item.record_count() == clean[1]["files"][item.relative]["rows"]


def test_file_id_is_stable_and_changes_with_content(source):
    before = {f.relative: f.file_id for f in discover(source)}
    assert before == {f.relative: f.file_id for f in discover(source)}
    with (source / "claims" / "HSP01" / "claims.csv").open("a", encoding="utf-8") as handle:
        handle.write("extra\n")
    after = {f.relative: f.file_id for f in discover(source)}
    assert [n for n in before if before[n] != after[n]] == ["claims/HSP01/claims.csv"]


def test_a_changed_header_is_rejected(source):
    path = source / "claims" / "HSP02" / "claims.csv"
    text = path.read_text(encoding="utf-8").replace("payer_id", "payer", 1)
    path.write_text(text, encoding="utf-8")
    with pytest.raises(SchemaMismatchError, match="HSP02"):
        discover(source)


def test_balanced_counts_pass():
    checked = check({"claim": {"input": 6, "accepted": 3, "duplicate": 1, "quarantined": 2}})
    require_balanced(checked)
    assert checked["claim"]["balanced"]


def test_a_lost_record_fails_reconciliation():
    checked = check({"claim": {"input": 6, "accepted": 3, "duplicate": 1, "quarantined": 1}})
    with pytest.raises(ReconciliationError):
        require_balanced(checked)


def test_sql_file_has_named_queries():
    queries = load_queries()
    assert len(queries) == 5
    assert all("SELECT" in q for q in queries.values())
