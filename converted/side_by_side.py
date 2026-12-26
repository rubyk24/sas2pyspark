"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_side_by_side(visits: DataFrame, drugs: DataFrame) -> DataFrame:
    """data side_by_side; (line 10)"""
    df = sas.merge(
        {"v": visits, "d": drugs}, ["member_id"], orders=[["visit_date", "_seq"], ["drug", "_seq"]]
    )
    # both = v and d;
    df = df.withColumn("both", sas.num(F.col("v") & F.col("d")))
    return df.select("member_id", "visit_date", "clinic", "drug", "days", "both")


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    visits = sas.prepare(tables["visits"], ["member_id", "visit_date", "clinic"], numbered=True)
    drugs = sas.prepare(tables["drugs"], ["member_id", "drug", "days"], numbered=True)
    # PROC SORT visits by member_id visit_date: no work here, later steps apply the order.
    # PROC SORT drugs by member_id drug: no work here, later steps apply the order.
    side_by_side = build_side_by_side(visits, drugs)
    return {
        "side_by_side": sas.finish(
            side_by_side, ["member_id", "visit_date", "clinic", "drug", "days", "both"], dates=["visit_date"]
        ),
    }
