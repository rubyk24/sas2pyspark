"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_summary(claims: DataFrame) -> DataFrame:
    """proc means data=claims noprint; (line 5)"""
    df = claims
    #   ! PROC MEANS leaves out rows where state or plan is missing.
    df = df.where((F.col("state") != "") & (F.col("plan") != ""))
    return sas.all_levels(
        df,
        ["state", "plan"],
        [
            F.count(F.lit(1)).cast("double").alias("_freq_"),
            F.count("paid").cast("double").alias("claims"),
            F.sum("paid").alias("total"),
            F.avg("paid").alias("average"),
            F.max("paid").alias("highest"),
        ],
    ).select("state", "plan", "_type_", "_freq_", "claims", "total", "average", "highest")


def build_by_state(claims: DataFrame) -> DataFrame:
    """proc means data=claims(where=(paid > 0)) nway noprint missing; (line 11)"""
    df = claims.where(sas.gt(F.col("paid"), 0))
    return (
        df.groupBy("state")
        .agg(
            F.lit(1.0).alias("_type_"),
            F.count(F.lit(1)).cast("double").alias("_freq_"),
            F.sum("paid").alias("total"),
            F.stddev_samp("paid").alias("spread"),
            F.count_if(F.col("paid").isNull()).cast("double").alias("empty"),
        )
        .select("state", F.col("_freq_").alias("rows"), "total", "spread", "empty")
    )


def build_shares(summary: DataFrame) -> DataFrame:
    """data shares; (line 17)"""
    df = summary
    # if _type_ = 3 and total > 0;
    df = df.where(sas.eq(F.col("_type_"), 3) & sas.gt(F.col("total"), 0))
    # if average > 500 then note = 'high';
    df = df.withColumn("note", F.when(sas.gt(F.col("average"), 500), "high").otherwise(""))
    return df.select("state", "plan", "_type_", "_freq_", "claims", "total", "average", "highest", "note")


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    claims = sas.prepare(tables["claims"], ["claim_id", "state", "plan", "paid"])
    summary = build_summary(claims)
    by_state = build_by_state(claims)
    shares = build_shares(summary)
    return {
        "summary": sas.finish(
            summary, ["state", "plan", "_type_", "_freq_", "claims", "total", "average", "highest"]
        ),
        "by_state": sas.finish(by_state, ["state", "rows", "total", "spread", "empty"]),
        "shares": sas.finish(
            shares, ["state", "plan", "_type_", "_freq_", "claims", "total", "average", "highest", "note"]
        ),
    }
