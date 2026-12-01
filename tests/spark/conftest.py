"""Spark session shared by the tests that need Spark and Delta.

Without PySpark or Java, these tests are skipped. In CI, ``DPF_REQUIRE_SPARK=1``
turns a missing PySpark or Java into a failure, so a broken setup cannot pass
silently.
"""

import importlib.util
import os
import shutil
import sys

import pytest

REQUIRE_SPARK = os.environ.get("DPF_REQUIRE_SPARK") == "1"

if REQUIRE_SPARK and importlib.util.find_spec("pyspark") is None:
    raise RuntimeError("DPF_REQUIRE_SPARK=1, but PySpark is not installed")


def _java_available() -> bool:
    java_home = os.environ.get("JAVA_HOME")
    if java_home and os.path.exists(os.path.join(java_home, "bin")):
        return True
    return shutil.which("java") is not None


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    if not _java_available():
        message = "Java is required to start Spark"
        if REQUIRE_SPARK:
            pytest.fail(message)
        pytest.skip(message)

    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    # Python workers must use the same interpreter as the tests (same minor version).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    warehouse = tmp_path_factory.mktemp("warehouse")
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("dpf-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
