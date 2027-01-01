import hashlib
from dataclasses import replace

import pytest

from mednova.generator import GeneratorConfig, generate, load_config
from mednova.generator.config import scaled
from mednova.money import to_cents, to_text
from mednova.validation import _read_ndjson, find_violations, read_claims, read_manifest


def digest(summary: dict) -> str:
    joined = "".join(f"{name}:{info['sha256']}\n" for name, info in summary["files"].items())
    return hashlib.sha256(joined.encode()).hexdigest()


def test_same_seed_gives_identical_files(tmp_path, config):
    assert generate(config, tmp_path / "a")["files"] == generate(config, tmp_path / "b")["files"]


def test_different_seed_gives_different_claims(tmp_path, config):
    a = generate(config, tmp_path / "a")
    b = generate(replace(config, seed=config.seed + 1), tmp_path / "b")
    assert digest(a) != digest(b)


def test_output_matches_the_recorded_fingerprint(tmp_path):
    """Runs on Windows and Linux in CI, so it also proves the output is portable.

    If you change the generator on purpose, update the expected value.
    """
    config = GeneratorConfig(seed=7, claims=200, patients=50, providers=20)
    expected = "fcf194615f29bb72eaebc8c7d2216dd47ab0d515d44fb9a3a4394e3032bf7f05"  # pragma: allowlist secret  # noqa: E501
    assert digest(generate(config, tmp_path)) == expected


def test_claim_volume_and_facilities(clean, config):
    _, summary = clean
    assert summary["unique_claims"] == config.claims
    assert summary["claim_versions"] > config.claims  # some adjustments exist
    assert summary["delivered_claim_records"] == summary["claim_versions"]
    for code in ("HSP01", "HSP02", "HSP03"):
        assert summary["files"][f"claims/{code}/claims.csv"]["rows"] > 0
    for code in ("HSP04", "HSP05"):
        assert summary["files"][f"claims/{code}/claims.ndjson"]["rows"] > 0


@pytest.mark.parametrize("cents,text", [(0, "0.00"), (5, "0.05"), (-150, "-1.50"), (1234, "12.34")])
def test_money_round_trip(cents, text):
    assert to_text(cents) == text
    assert to_cents(text) == cents


@pytest.mark.parametrize(
    "settings",
    [
        {"claims": 1},
        {"adjustment_rate": 1.5},
        {"defect_rates": {"typo": 0.1}},
        {"defect_rates": {"date_order": 0.6}},
    ],
)
def test_invalid_settings_are_rejected(settings):
    with pytest.raises(ValueError):
        GeneratorConfig(**settings)


def test_unknown_setting_in_file_is_rejected(tmp_path):
    path = tmp_path / "bad.toml"
    path.write_text("clams = 5\n", encoding="utf-8")
    with pytest.raises(ValueError, match="clams"):
        load_config(path)


def test_batches_give_unique_ids_and_consistent_relationships(tmp_path, config):
    batched = replace(config, batch_size=128)  # 1,000 claims in eight batches
    summary = generate(batched, tmp_path)
    assert summary["files"] == generate(batched, tmp_path / "again")["files"]
    headers, lines = read_claims(tmp_path)
    assert len({number for _, number, _ in headers}) == config.claims
    events = _read_ndjson(tmp_path / "events" / "claim_status_events.ndjson")
    assert len({e["event_id"] for e in events}) == len(events)
    assert find_violations(tmp_path) == read_manifest(tmp_path)
    assert all(lines[key] for key in headers)


def test_batches_are_not_copies_of_each_other(tmp_path, config):
    generate(replace(config, batch_size=500, defect_rates={}), tmp_path)
    headers, _ = read_claims(tmp_path)
    amounts = {
        int(n[-7:]): rows[0]["total_charge"] for (_, n, v), rows in headers.items() if v == 1
    }
    assert [amounts[i] for i in range(1, 501)] != [amounts[i] for i in range(501, 1001)]


def test_scale_multiplies_claims_and_patients(config):
    big = scaled(config, 25)
    assert (big.claims, big.patients, big.providers) == (
        config.claims * 25,
        config.patients * 25,
        config.providers,
    )
