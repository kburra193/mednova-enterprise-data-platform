import os
import shutil

import pytest

# CI sets REQUIRE_SPARK=1 so a missing Java or PySpark fails loudly instead of skipping.
REQUIRED = os.environ.get("REQUIRE_SPARK") == "1"


@pytest.fixture(scope="session")
def spark():
    if not REQUIRED and not (shutil.which("java") or os.environ.get("JAVA_HOME")):
        pytest.skip("Java not found")
    from mednova.pipeline.session import get_spark

    session = get_spark("mednova-tests", delta=True)
    yield session
    session.stop()
