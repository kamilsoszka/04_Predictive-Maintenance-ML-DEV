"""Shared SparkSession fixture for PySpark and chispa unit tests."""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession


def _ensure_compatible_java_home() -> None:
    current = os.environ.get("JAVA_HOME", "")
    if current and ("17" in current or "21" in current):
        return

    candidates = sorted(
        [
            *Path("/usr/local/sdkman/candidates/java").glob("17*"),
            *Path("/usr/local/sdkman/candidates/java").glob("21*"),
            *Path("/usr/lib/jvm").glob("*17*"),
            *Path("/usr/lib/jvm").glob("*21*"),
            Path.home() / ".local" / "jdk-17",
        ]
    )
    for candidate in candidates:
        if (candidate / "bin" / "java").is_file():
            os.environ["JAVA_HOME"] = str(candidate)
            os.environ["PATH"] = f"{candidate / 'bin'}:{os.environ.get('PATH', '')}"
            return


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    _ensure_compatible_java_home()
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    session = (
        SparkSession.builder.master("local[1]")
        .appName("pm-analytics-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    yield session
    session.stop()
