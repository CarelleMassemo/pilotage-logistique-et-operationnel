"""Shared pytest fixtures for local Spark 3.5 unit tests."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

SRC_DIR = str(Path(__file__).resolve().parent.parent / "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Provide a single local[*] SparkSession configured in Europe/Paris."""
    session = (
        SparkSession.builder.master("local[2]")
        .appName("globaltech-pytest")
        .config("spark.sql.session.timeZone", "Europe/Paris")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
