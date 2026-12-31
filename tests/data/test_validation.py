from collections import Counter
from dataclasses import replace

from mednova.generator import generate
from mednova.generator.config import DEFECT_TYPES
from mednova.validation import (
    _read_csv,
    _read_ndjson,
    find_violations,
    read_claims,
    read_manifest,
)


def test_clean_data_has_no_violations(clean):
    assert find_violations(clean[0]) == set()


def test_every_injected_defect_is_detected_and_nothing_else(defective):
    assert find_violations(defective[0]) == read_manifest(defective[0])


def test_defect_counts_follow_the_configured_rates(defective, config):
    counts = Counter(name for name, *_ in read_manifest(defective[0]))
    for name in DEFECT_TYPES:
        assert counts[name] == round(config.claims * config.defect_rates[name])


def test_a_single_defect_type_can_be_switched_on(tmp_path, config):
    generate(replace(config, defect_rates={"date_order": 0.01}), tmp_path)
    assert Counter(name for name, *_ in find_violations(tmp_path)) == {"date_order": 10}


def test_defect_rates_do_not_change_reference_data_or_events(clean, defective):
    for name, info in clean[1]["files"].items():
        if name.startswith(("reference/", "events/")):
            assert defective[1]["files"][name] == info


def test_clean_claims_reference_existing_patients_and_providers(clean):
    root = clean[0]
    patients = {r["patient_id"] for r in _read_csv(root / "reference" / "patients.csv")}
    providers = {r["provider_id"] for r in _read_csv(root / "reference" / "providers.csv")}
    headers, lines = read_claims(root)
    for key, records in headers.items():
        assert records[0]["patient_id"] in patients
        assert records[0]["provider_id"] in providers
        assert lines[key]


def test_events_describe_existing_claims_in_time_order(clean):
    root = clean[0]
    events = _read_ndjson(root / "events" / "claim_status_events.ndjson")
    headers, _ = read_claims(root)
    keys = {(e["facility_code"], e["claim_number"], e["claim_version"]) for e in events}
    assert keys == set(headers)
    assert len({e["event_id"] for e in events}) == len(events)
    times = [e["event_time"] for e in events]
    assert times == sorted(times)
