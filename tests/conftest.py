from dataclasses import replace
from pathlib import Path

import pytest

from mednova.generator import generate, load_config

CONFIG = Path(__file__).resolve().parents[1] / "config" / "generator.toml"
SMALL = {"claims": 1_000, "patients": 500, "providers": 100}


@pytest.fixture(scope="session")
def config():
    return load_config(CONFIG, **SMALL)


@pytest.fixture(scope="session")
def defective(tmp_path_factory, config):
    """A small dataset with the default defect rates: (folder, manifest summary)."""
    out = tmp_path_factory.mktemp("defective")
    return out, generate(config, out)


@pytest.fixture(scope="session")
def clean(tmp_path_factory, config):
    out = tmp_path_factory.mktemp("clean")
    return out, generate(replace(config, defect_rates={}), out)
