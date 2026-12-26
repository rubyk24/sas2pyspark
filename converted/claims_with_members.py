"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_matched_and_no_member(
    claims: DataFrame, members: DataFrame
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """data matched no_member(keep=claim_id member_id paid) no_claims(keep=member_i ...; (line 9)"""
    df = sas.lookup({"has_claim": claims, "has_member": members}, ["member_id"])
    # if has_claim and has_member then
    df = df.withColumn("_if1", F.col("has_claim") & F.col("has_member"))
    # output matched;
    matched = df.where(F.col("_if1")).select("claim_id", "member_id", "paid", "state", "birth_date")
    # else if has_claim then
    # output no_member;
    no_member = df.where(~F.col("_if1") & F.col("has_claim")).select("claim_id", "member_id", "paid")
    # else
    # output no_claims;
    no_claims = df.where(~F.col("_if1") & ~F.col("has_claim")).select("member_id", "state")
    return matched, no_member, no_claims


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    claims = sas.prepare(tables["claims"], ["claim_id", "member_id", "paid"])
    members = sas.with_key(
        sas.prepare(tables["members"], ["member_id", "state", "birth_date"]), ["member_id"]
    )
    # PROC SORT claims by member_id: no work here, later steps apply the order.
    # PROC SORT members by member_id: no work here, later steps apply the order.
    matched, no_member, no_claims = build_matched_and_no_member(claims, members)
    return {
        "matched": sas.finish(
            matched, ["claim_id", "member_id", "paid", "state", "birth_date"], dates=["birth_date"]
        ),
        "no_member": sas.finish(no_member, ["claim_id", "member_id", "paid"]),
        "no_claims": sas.finish(no_claims, ["member_id", "state"]),
    }
