"""A quick conversion of the first PROC MEANS in state_summary.sas.

PROC MEANS leaves out rows without a state or plan, and their money with them. cube() keeps them
as groups of their own.
"""

from pyspark.sql import functions as F


def run(tables):
    df = (
        tables["claims"]
        .cube("state", "plan")
        .agg(
            (3 - F.grouping_id()).cast("double").alias("_type_"),
            F.count("*").cast("double").alias("_freq_"),
            F.count("paid").cast("double").alias("claims"),
            F.sum("paid").alias("total"),
            F.avg("paid").alias("average"),
            F.max("paid").alias("highest"),
        )
    )
    return {"summary": df.fillna("", ["state", "plan"])}
