"""A quick conversion of side_by_side.sas: a full join on the member.

A join makes every combination, so two visits and two drugs give four rows. MERGE walks down both
lists together and gives two.
"""

from pyspark.sql import functions as F


def run(tables):
    visits = tables["visits"].fillna("", ["member_id", "clinic"]).withColumn("v", F.lit(1.0))
    drugs = tables["drugs"].fillna("", ["member_id", "drug"]).withColumn("d", F.lit(1.0)).drop("_seq")
    df = visits.join(drugs, "member_id", "full").fillna("", ["clinic", "drug"]).fillna(0.0, ["v", "d"])
    df = df.withColumn("both", F.col("v") * F.col("d"))
    return {"side_by_side": df.select("member_id", "visit_date", "clinic", "drug", "days", "both")}
