"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_claim_sizes(claims: DataFrame) -> DataFrame:
    """data claim_sizes; (line 5)"""
    df = claims
    # where ...;
    df = df.where(F.col("status") != "VOID")
    # if paid < 100 then size = 'Small';
    #   else if paid < 1000 then size = 'Medium';
    #   else size = 'Large';
    #   ! A missing paid counts as smaller, so it is included here.
    #   ! 'Medium' is cut to 'Mediu': size has length 5.
    df = df.withColumn(
        "size",
        F.when(sas.lt(F.col("paid"), 100), "Small")
        .when(sas.lt(F.col("paid"), 1000), "Mediu")
        .otherwise("Large"),
    )
    # high = (paid >= 1000);
    df = df.withColumn("high", sas.num(sas.ge(F.col("paid"), 1000)))
    return df.select("claim_id", "member_id", "paid", "status", "size", "high")


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    claims = sas.prepare(tables["claims"], ["claim_id", "member_id", "paid", "status"])
    claim_sizes = build_claim_sizes(claims)
    return {
        "claim_sizes": sas.finish(claim_sizes, ["claim_id", "member_id", "paid", "status", "size", "high"]),
    }
