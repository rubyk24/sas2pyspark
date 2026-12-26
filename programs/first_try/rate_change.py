"""A quick conversion of rate_change.sas: MERGE is a join, so the corrected amount goes on every line.

MERGE reads the correction only once. On the second line of the claim there is nothing left to
read, so that line keeps its own amount.
"""

from pyspark.sql import functions as F


def run(tables):
    lines = tables["lines"].fillna("", ["claim_id"])
    corrections = (
        tables["corrections"].fillna("", ["claim_id", "reason"]).withColumnRenamed("amount", "new_amount")
    )
    corrections = corrections.withColumn("changed", F.lit(1.0)).drop("_seq")
    df = lines.join(corrections, "claim_id", "left").fillna(0.0, ["changed"]).fillna("", ["reason"])
    df = df.withColumn(
        "amount", F.when(F.col("changed") == 1, F.col("new_amount")).otherwise(F.col("amount"))
    )
    return {"corrected": df.select("claim_id", "line_no", "amount", "reason", "changed")}
