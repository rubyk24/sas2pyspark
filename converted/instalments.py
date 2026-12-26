"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_instalments(debts: DataFrame) -> DataFrame:
    df = debts.where(sas.gt(F.col("amount"), 0) & sas.ge(F.col("monthly"), 50))
    df = df.withColumn("month", F.ceil(sas.divide(F.col("amount"), F.col("monthly"))).cast("double"))
    df = df.withColumn("pays", F.col("amount") - (F.col("month") - 1) * F.col("monthly"))
    return df.select("debt_id", "amount", "monthly", "month", "pays")


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    debts = sas.prepare(tables["debts"], ["debt_id", "amount", "monthly"], numbered=True)
    instalments = build_instalments(debts)
    return {
        "instalments": sas.finish(instalments, ["debt_id", "amount", "monthly", "month", "pays"]),
    }
