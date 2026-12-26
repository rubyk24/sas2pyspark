"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_running_totals(claims: DataFrame) -> DataFrame:
    """data running_totals; (line 9)"""
    df = sas.edges(claims, ["member_id"], order=["member_id", "service_date", "_seq"])
    # if first.member_id then do;
    #     total = 0;
    #     strict = 0;
    #     highest = .;
    #   end;
    #   (the window functions below start again for every member_id)
    # total + paid;
    by_member_id = sas.group(["member_id"], ["service_date", "_seq"])
    df = df.withColumn("total", sas.running_sum(F.col("paid"), by_member_id))
    # strict = strict + paid;
    #   ! One missing value makes strict missing for the rest of the group.
    df = df.withColumn("strict", sas.running_total(F.col("paid"), by_member_id))
    # highest = max(highest, paid);
    df = df.withColumn("highest", sas.running_max(F.col("paid"), by_member_id, start=sas.missing()))
    # if paid > 500 then large + 1;
    all_rows = sas.group([], ["member_id", "service_date", "_seq"])
    df = df.withColumn("large", sas.running_sum(F.when(sas.gt(F.col("paid"), 500), F.lit(1.0)), all_rows))
    # days_since = service_date - lag(service_date);
    df = df.withColumn("days_since", F.col("service_date") - sas.previous(F.col("service_date"), all_rows))
    # if first.member_id then days_since = .;
    df = df.withColumn(
        "days_since", F.when(F.col("first_member_id"), sas.missing()).otherwise(F.col("days_since"))
    )
    return df.select("member_id", "service_date", "paid", "total", "strict", "highest", "large", "days_since")


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    claims = sas.prepare(tables["claims"], ["member_id", "service_date", "paid"], numbered=True)
    # PROC SORT claims by member_id service_date: no work here, later steps apply the order.
    running_totals = build_running_totals(claims)
    return {
        "running_totals": sas.finish(
            running_totals,
            ["member_id", "service_date", "paid", "total", "strict", "highest", "large", "days_since"],
            dates=["service_date"],
        ),
    }
