"""A small local Spark for proving programs. Converted code itself runs on any Spark 4."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

from pyspark.sql import SparkSession


def find_java() -> str | None:
    """JAVA_HOME of a Java 17 or newer. Homebrew installs Java without putting it on the path."""
    homes = [os.environ.get("JAVA_HOME")]
    if found := shutil.which("java"):
        homes.append(str(Path(found).resolve().parents[1]))
    for base in ("/opt/homebrew/opt", "/usr/local/opt", "/usr/lib/jvm"):
        homes += sorted(map(str, Path(base).glob("*openjdk*")), reverse=True) if Path(base).is_dir() else []
    for home in filter(None, homes):
        for java in (Path(home) / "bin/java", Path(home) / "libexec/openjdk.jdk/Contents/Home/bin/java"):
            if not java.exists():
                continue
            says = subprocess.run([str(java), "-version"], capture_output=True, text=True, check=False).stderr
            version = re.search(r'version "(\d+)', says)
            if version and int(version.group(1)) >= 17:
                return str(java.parents[1])
    return None


def local_spark(cores: int = 4) -> SparkSession:
    if java := find_java():
        os.environ["JAVA_HOME"] = java
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    spark = (
        SparkSession.builder.master(f"local[{cores}]")
        .appName("sas2pyspark")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.log.level", "ERROR")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
