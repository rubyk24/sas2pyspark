"""A quick conversion of coverage_periods.sas: a new period starts when the row before has ended.

A short period inside a longer one hides the longer end. The row after it then seems to start a
new period.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F


def run(tables):
    member = Window.partitionBy("member_id").orderBy("start_date", "end_date")
    df = tables["cover"].fillna("", ["member_id"]).where("start_date <= end_date")
    df = df.withColumn("last_end", F.lag("end_date").over(member))
    new = F.when(F.col("start_date") <= F.date_add("last_end", 1), 0).otherwise(1)
    df = df.withColumn("period", F.sum(new).over(member))
    df = df.groupBy("member_id", "period").agg(
        F.min("start_date").alias("from_date"), F.max("end_date").alias("to_date")
    )
    return {"coverage_periods": df.select("member_id", "from_date", "to_date")}
