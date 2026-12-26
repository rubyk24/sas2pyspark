"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_shares(claims: DataFrame) -> DataFrame:
    """create table shares as select claim_id, member_id, paid, sum(paid) as member ...; (line 6)"""
    df = claims
    #   ! The total is put back on every row of its group, as SAS does (remerging).
    group = sas.every(F.col("member_id"))
    df = df.select(
        "claim_id",
        "member_id",
        "paid",
        F.sum(F.col("paid")).over(group).alias("member_total"),
        (sas.divide(F.col("paid"), F.sum(F.col("paid")).over(group))).alias("share"),
        (
            sas.eq(F.col("paid"), F.max(F.col("paid")).over(group))
            | sas.gt(F.sum(F.col("paid")).over(group), 1000)
        ).alias("_keep"),
    )
    df = df.where("_keep")
    df = df.select("claim_id", "member_id", "paid", "member_total", "share")
    return df


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    claims = sas.prepare(tables["claims"], ["claim_id", "member_id", "paid"])
    shares = build_shares(claims)
    return {
        "shares": sas.finish(shares, ["claim_id", "member_id", "paid", "member_total", "share"]),
    }
