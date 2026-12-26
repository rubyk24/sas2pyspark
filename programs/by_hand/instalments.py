"""instalments.sas, line 5: DO WHILE. Written by hand; the prover checks it like any other step.

The loop takes off one instalment per turn, so the number of turns is a division, rounded up, and the
last payment is what is left after all the full ones.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_instalments(debts: DataFrame) -> DataFrame:
    df = debts.where(sas.gt(F.col("amount"), 0) & sas.ge(F.col("monthly"), 50))
    df = df.withColumn("month", F.ceil(sas.divide(F.col("amount"), F.col("monthly"))).cast("double"))
    df = df.withColumn("pays", F.col("amount") - (F.col("month") - 1) * F.col("monthly"))
    return df.select("debt_id", "amount", "monthly", "month", "pays")
