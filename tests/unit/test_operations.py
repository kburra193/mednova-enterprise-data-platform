"""Delta deliveries, run locking and monitoring. No Spark needed."""

import pytest

from mednova.generator.delta import generate_delta
from mednova.pipeline.lock import PipelineLocked, lake_lock
from mednova.pipeline.monitor import alerts
from mednova.validation import read_claims


def test_delta_is_repeatable_and_contains_new_corrected_and_resent(tmp_path, config, defective):
    first = generate_delta(config, tmp_path / "a")
    assert first["files"] == generate_delta(config, tmp_path / "b")["files"]
    assert first["new_claims"] > 0 and first["corrections"] > 0 and first["resends"] > 0
    base, _ = read_claims(defective[0])
    delta, _ = read_claims(tmp_path / "a")
    base_numbers = {n for _, n, _ in base}
    assert any(version == 2 and n in base_numbers for _, n, version in delta)
    assert any(n not in base_numbers for _, n, _ in delta)
    resent = [k for k in delta if k in base]
    assert resent and all(delta[k][0] == base[k][0] for k in resent)


def test_a_second_writer_is_refused_and_the_lock_is_released(tmp_path):
    with lake_lock(tmp_path), pytest.raises(PipelineLocked), lake_lock(tmp_path):
        pass
    with lake_lock(tmp_path):
        pass


def _run(status="succeeded", total=1000, bad=5):
    return {
        "run_id": "r",
        "status": status,
        "mode": "full",
        "counts": {"claim": {"input": total, "quarantined": bad}},
    }


def test_monitoring_alerts():
    assert alerts([_run(), _run()]) == []
    assert "failed" in alerts([_run(), _run("failed")])[0]
    assert "quarantine rate" in alerts([_run(bad=100)])[0]
    assert "volume" in alerts([_run(), _run(total=2000)])[0]
