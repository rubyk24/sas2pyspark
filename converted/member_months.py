"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_member_months(cover: DataFrame) -> DataFrame:
    """data member_months; (line 5)"""
    df = cover
    # if start_date = . or end_date = . then delete;
    df = df.where(~(F.col("start_date").isNull() | F.col("end_date").isNull()))
    df = df.withColumn(
        "i", F.explode(sas.counter(0, sas.intck("month", F.col("start_date"), F.col("end_date"))))
    )
    # do i = 0 to intck('month', start_date, end_date);  → one row per turn
    # month = intnx('month', start_date, i);
    df = df.withColumn("month", sas.intnx("month", F.col("start_date"), F.col("i")))
    # full = (start_date <= month and intnx('month', month, 0, 'e') <= end_date);
    df = df.withColumn(
        "full",
        sas.num(
            sas.le(F.col("start_date"), F.col("month"))
            & sas.le(sas.intnx("month", F.col("month"), 0, "e"), F.col("end_date"))
        ),
    )
    # output;
    return df.select("member_id", "plan", "month", "full")


def build_months_by_plan(member_months: DataFrame) -> DataFrame:
    """proc means data=member_months nway noprint; (line 17)"""
    df = member_months
    #   ! PROC MEANS leaves out rows where month or plan is missing.
    df = df.where(F.col("month").isNotNull() & (F.col("plan") != ""))
    return (
        df.groupBy("month", "plan")
        .agg(
            F.lit(3.0).alias("_type_"),
            F.count(F.lit(1)).cast("double").alias("_freq_"),
            F.count("full").cast("double").alias("members"),
            F.sum("full").alias("full_months"),
        )
        .select("month", "plan", "members", "full_months")
    )


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    cover = sas.prepare(tables["cover"], ["member_id", "start_date", "end_date", "plan"])
    member_months = build_member_months(cover)
    months_by_plan = build_months_by_plan(member_months)
    return {
        "member_months": sas.finish(member_months, ["member_id", "plan", "month", "full"], dates=["month"]),
        "months_by_plan": sas.finish(
            months_by_plan, ["month", "plan", "members", "full_months"], dates=["month"]
        ),
    }
