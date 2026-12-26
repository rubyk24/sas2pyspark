"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_small_and_large(claims: DataFrame) -> tuple[DataFrame, DataFrame, DataFrame, DataFrame]:
    """data small large rejected(keep=claim_id reason) audit(keep=seen total); (line 5)"""
    df = claims.withColumn("eof", sas.is_last(["_seq"]))
    rejected = []
    # if amount = . then do;
    df = df.withColumn("_if1", F.col("amount").isNull())
    # reason = 'no amount';
    df = df.withColumn("reason", F.when(F.col("_if1"), "no amount").otherwise(""))
    # output rejected;
    rejected.append(df.where(F.col("_if1")).select("reason", "claim_id"))
    # else if amount < 0 then do;
    df = df.withColumn("_if2", sas.lt(F.col("amount"), 0))
    # reason = 'negative: ' || kind;
    df = df.withColumn(
        "reason",
        F.when(
            ~F.col("_if1") & F.col("_if2"), F.rtrim(F.concat(F.lit("negative: "), F.col("kind")))
        ).otherwise(F.col("reason")),
    )
    # output rejected;
    rejected.append(df.where(~F.col("_if1") & F.col("_if2")).select("reason", "claim_id"))
    # else
    # seen + 1;
    all_rows = sas.group([], ["_seq"])
    df = df.withColumn("seen", sas.running_sum(F.when(~F.col("_if1") & ~F.col("_if2"), F.lit(1.0)), all_rows))
    # total + amount;
    df = df.withColumn(
        "total", sas.running_sum(F.when(~F.col("_if1") & ~F.col("_if2"), F.col("amount")), all_rows)
    )
    # if amount > 1000 then do;
    df = df.withColumn("_if3", sas.gt(F.col("amount"), 1000))
    # if checked ne 'Y' then flag = 1;
    df = df.withColumn(
        "flag", F.when(~F.col("_if1") & ~F.col("_if2") & F.col("_if3"), F.when(F.col("checked") != "Y", 1.0))
    )
    # output large;
    large = df.where(~F.col("_if1") & ~F.col("_if2") & F.col("_if3")).select(
        "reason", "claim_id", "amount", "kind", "checked", "seen", "total", "flag"
    )
    # else
    # output small;
    small = df.where(~F.col("_if1") & ~F.col("_if2") & ~F.col("_if3")).select(
        "reason", "claim_id", "amount", "kind", "checked", "seen", "total", "flag"
    )
    # if eof then output audit;
    audit = df.where(F.col("eof")).select("seen", "total")
    return small, large, sas.union(*rejected), audit


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    claims = sas.prepare(tables["claims"], ["claim_id", "amount", "kind", "checked"], numbered=True)
    small, large, rejected, audit = build_small_and_large(claims)
    return {
        "small": sas.finish(
            small, ["reason", "claim_id", "amount", "kind", "checked", "seen", "total", "flag"]
        ),
        "large": sas.finish(
            large, ["reason", "claim_id", "amount", "kind", "checked", "seen", "total", "flag"]
        ),
        "rejected": sas.finish(rejected, ["reason", "claim_id"]),
        "audit": sas.finish(audit, ["seen", "total"]),
    }
