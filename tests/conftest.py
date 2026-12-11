import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("lastmile-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def raw_scans(spark):
    from dataclasses import asdict
    from lastmile.events import generate_day
    from lastmile.transforms import RAW_SCHEMA

    rows = [asdict(e) for e in generate_day(packages=300, routes=8, seed=7)]
    return spark.createDataFrame(rows, schema=RAW_SCHEMA)
