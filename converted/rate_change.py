"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_corrected(lines: DataFrame, corrections: DataFrame) -> DataFrame:
    """data corrected; (line 10)"""
    df = sas.merge({"l": lines, "c": corrections}, ["claim_id"], orders=[["line_no", "_seq"], ["_seq"]])
    # if l;
    df = df.where(F.col("l"))
    # changed = c;
    df = df.withColumn("changed", sas.num(F.col("c")))
    return df.select("claim_id", "line_no", "amount", "reason", "changed")


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    lines = sas.prepare(tables["lines"], ["claim_id", "line_no", "amount"], numbered=True)
    corrections = sas.prepare(tables["corrections"], ["claim_id", "amount", "reason"], numbered=True)
    # PROC SORT lines by claim_id line_no: no work here, later steps apply the order.
    # PROC SORT corrections by claim_id: no work here, later steps apply the order.
    corrected = build_corrected(lines, corrections)
    return {
        "corrected": sas.finish(corrected, ["claim_id", "line_no", "amount", "reason", "changed"]),
    }
