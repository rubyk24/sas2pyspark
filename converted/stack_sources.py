"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_all_claims(hospital: DataFrame, doctor: DataFrame) -> DataFrame:
    """data all_claims; (line 6)"""
    df = sas.stack(hospital, doctor.select("claim_id", "paid", F.col("visit_type").alias("kind")))
    df = df.withColumn("h", F.col("_part") == 0)
    df = df.withColumn("d", F.col("_part") == 1)
    # if h then source = 'IP';
    #   else source = 'DOCTOR';
    #   ! 'DOCTOR' is cut to 'DO': source has length 2.
    df = df.withColumn("source", F.when(F.col("h"), "IP").otherwise("DO"))
    # if d and kind = '' then kind = 'none';
    df = df.withColumn("kind", F.when(F.col("d") & (F.col("kind") == ""), "none").otherwise(F.col("kind")))
    # per_day = paid / days_in;
    df = df.withColumn("per_day", sas.divide(F.col("paid"), F.col("days_in")))
    return df.select("claim_id", "paid", "days_in", "kind", "source", "per_day")


def build_in_order(hospital: DataFrame, doctor: DataFrame) -> DataFrame:
    """data in_order; (line 17)"""
    df = sas.stack(hospital, doctor)
    df = sas.edges(df, ["claim_id"], order=["claim_id", "_part", "_seq"])
    # if first.claim_id then line = 0;
    #   (the window functions below start again for every claim_id)
    # line + 1;
    by_claim_id = sas.group(["claim_id"], ["_part", "_seq"])
    df = df.withColumn("line", sas.running_sum(F.lit(1.0), by_claim_id))
    return df.select("claim_id", "paid", "days_in", "visit_type", "line")


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    hospital = sas.prepare(tables["hospital"], ["claim_id", "paid", "days_in"], numbered=True)
    doctor = sas.prepare(tables["doctor"], ["claim_id", "paid", "visit_type"], numbered=True)
    all_claims = build_all_claims(hospital, doctor)
    # PROC SORT hospital by claim_id: no work here, later steps apply the order.
    # PROC SORT doctor by claim_id: no work here, later steps apply the order.
    in_order = build_in_order(hospital, doctor)
    return {
        "all_claims": sas.finish(all_claims, ["claim_id", "paid", "days_in", "kind", "source", "per_day"]),
        "in_order": sas.finish(in_order, ["claim_id", "paid", "days_in", "visit_type", "line"]),
    }
