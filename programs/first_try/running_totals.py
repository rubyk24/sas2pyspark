"""A quick conversion of the running total in running_totals.sas.

`total + paid` starts at zero and skips a missing amount. A window sum over nothing is NULL, and
claims on the same day are added all at once.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F


def run(tables):
    member = Window.partitionBy("member_id").orderBy("service_date")
    df = tables["claims"].withColumn("total", F.sum("paid").over(member))
    df = df.withColumn("strict", F.col("total")).withColumn("highest", F.max("paid").over(member))
    df = df.withColumn(
        "large",
        F.sum(F.when(F.col("paid") > 500, 1.0).otherwise(0.0)).over(
            Window.orderBy("member_id", "service_date")
        ),
    )
    df = df.withColumn(
        "days_since", F.datediff("service_date", F.lag("service_date").over(member)).cast("double")
    )
    df = df.fillna("", ["member_id"])
    return {
        "running_totals": df.select(
            "member_id", "service_date", "paid", "strict", "highest", "total", "large", "days_since"
        )
    }
