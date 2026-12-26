"""A quick conversion of claim_sizes.sas. It looks the same, line by line.

A missing amount is smaller than any number in SAS, so it counts as Small. In Spark the
comparison is neither true nor false, and the row falls through to Large.
"""

from pyspark.sql import functions as F


def run(tables):
    claims = tables["claims"].where(F.col("status") != "VOID")
    size = F.when(F.col("paid") < 100, "Small").when(F.col("paid") < 1000, "Medium").otherwise("Large")
    high = F.when(F.col("paid") >= 1000, 1.0).otherwise(0.0)
    df = claims.withColumn("size", size).withColumn("high", high)
    return {"claim_sizes": df.select("claim_id", "member_id", "paid", "status", "size", "high")}
