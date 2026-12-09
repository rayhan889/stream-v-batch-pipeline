import os
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

SDKMANRC = Path(__file__).parents[2] / ".sdkmanrc"
SDKMAN_JAVA = Path(os.environ.get("SDKMAN_DIR", Path.home() / ".sdkman")) / "candidates/java"


def pinned_java_home() -> Path | None:
    for line in SDKMANRC.read_text().splitlines():
        key, _, version = line.partition("=")
        if key.strip() == "java":
            home = SDKMAN_JAVA / version.strip()
            return home if home.is_dir() else None
    return None


java_home = pinned_java_home()
if java_home is not None:
    os.environ["JAVA_HOME"] = str(java_home)
    os.environ["PATH"] = f"{java_home / 'bin'}{os.pathsep}{os.environ['PATH']}"

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")  # type: ignore
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
