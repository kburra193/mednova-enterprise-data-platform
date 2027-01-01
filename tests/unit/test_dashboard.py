import copy
import json

import pytest

from mednova import dashboard


def test_engineering_file_comes_from_the_recorded_benchmarks():
    document = dashboard.engineering()
    dashboard.validate("engineering_benchmarks", document)
    assert [r["scale"] for r in document["incremental_vs_full"]] == [10, 50, 100]
    assert all(r["results_match"] for r in document["incremental_vs_full"])
    committed = dashboard.DATA / "engineering_benchmarks.json"
    assert json.loads(committed.read_text(encoding="utf-8")) == document


def test_committed_files_are_valid():
    for name in dashboard.KINDS:
        path = dashboard.DATA / f"{name}.json"
        if path.exists():
            dashboard.validate(name, json.loads(path.read_text(encoding="utf-8")))


def test_an_inconsistent_file_is_rejected():
    document = copy.deepcopy(dashboard.engineering())
    document["kind"] = "business"
    with pytest.raises(dashboard.InvalidDocument):
        dashboard.validate("engineering_benchmarks", document)
