"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_totals(costs: DataFrame) -> DataFrame:
    """proc means data=costs(where=(quarter in ('Q1', 'Q2', 'Q3', 'Q4'))) nway noprint; (line 5)"""
    df = costs.where(F.col("quarter").isin("Q1", "Q2", "Q3", "Q4"))
    #   ! PROC MEANS leaves out rows where provider or quarter is missing.
    df = df.where((F.col("provider") != "") & (F.col("quarter") != ""))
    return (
        df.groupBy("provider", "quarter")
        .agg(
            F.lit(3.0).alias("_type_"),
            F.count(F.lit(1)).cast("double").alias("_freq_"),
            F.sum("paid").alias("paid"),
        )
        .select("provider", "quarter", "paid")
    )


def build_quarters_across(totals: DataFrame) -> DataFrame:
    # Naming the quarters keeps the columns the same for every run, and saves Spark from looking for them.
    names = ["Q1", "Q2", "Q3", "Q4"]
    wide = totals.groupBy("provider").pivot("quarter", names).agg(F.first("paid"))
    return wide.select("provider", *[F.col(n).alias(n.lower()) for n in names])


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    costs = sas.prepare(tables["costs"], ["provider", "quarter", "paid"])
    totals = build_totals(costs)
    quarters_across = build_quarters_across(totals)
    return {
        "totals": sas.finish(totals, ["provider", "quarter", "paid"]),
        "quarters_across": sas.finish(quarters_across, ["provider", "q1", "q2", "q3", "q4"]),
    }
