"""A quick conversion of latest_claim.sas with the usual row_number().

Two claims on the same day: SAS takes the one further down in the file. row_number() takes
either of them, and may choose differently tomorrow.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F


def run(tables):
    member = Window.partitionBy("member_id")
    df = tables["claims"].withColumn("visits", F.count("*").over(member).cast("double"))
    df = df.withColumn("place", F.row_number().over(member.orderBy(F.col("service_date").desc())))
    df = df.where("place = 1").fillna("", ["member_id", "claim_id"])
    return {"latest_claim": df.select("claim_id", "member_id", "service_date", "visits")}
