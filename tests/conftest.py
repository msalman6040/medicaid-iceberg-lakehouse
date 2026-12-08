import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    from lakehouse.spark import build_spark
    s = build_spark(app="tests", warehouse=str(tmp_path_factory.mktemp("warehouse")))
    yield s
    s.stop()


@pytest.fixture(scope="session")
def landing(tmp_path_factory):
    from lakehouse.generate_data import generate
    return generate(tmp_path_factory.mktemp("landing"))


@pytest.fixture(scope="session")
def lake(spark, landing):
    """Run every batch once; tests then inspect the resulting tables."""
    from lakehouse.pipeline import run
    results = run(spark, landing)
    return {"spark": spark, "landing": landing, "results": results}
