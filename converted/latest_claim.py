"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_latest_claim(sorted: DataFrame) -> DataFrame:
    """data latest_claim; (line 9)"""
    df = sas.edges(sorted, ["member_id"], order=["member_id", "service_date", "_seq"])
    # if first.member_id then visits = 0;
    #   (the window functions below start again for every member_id)
    # visits + 1;
    by_member_id = sas.group(["member_id"], ["service_date", "_seq"])
    df = df.withColumn("visits", sas.running_sum(F.lit(1.0), by_member_id))
    # if last.member_id;
    df = df.where(F.col("last_member_id"))
    return df.select("claim_id", "member_id", "service_date", "visits")


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    claims = sas.prepare(tables["claims"], ["claim_id", "member_id", "service_date", "paid"], numbered=True)
    # PROC SORT claims by member_id service_date: no work here, later steps apply the order.
    sorted = claims
    latest_claim = build_latest_claim(sorted)
    return {
        "sorted": sas.finish(
            sorted, ["claim_id", "member_id", "service_date", "paid"], dates=["service_date"]
        ),
        "latest_claim": sas.finish(
            latest_claim, ["claim_id", "member_id", "service_date", "visits"], dates=["service_date"]
        ),
    }
