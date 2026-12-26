"""quarters_across.sas, line 11: PROC TRANSPOSE. Written by hand; the prover checks it like any other step."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_quarters_across(totals: DataFrame) -> DataFrame:
    # Naming the quarters keeps the columns the same for every run, and saves Spark from looking for them.
    names = ["Q1", "Q2", "Q3", "Q4"]
    wide = totals.groupBy("provider").pivot("quarter", names).agg(F.first("paid"))
    return wide.select("provider", *[F.col(n).alias(n.lower()) for n in names])
