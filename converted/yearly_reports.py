"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_claims_2023(claims: DataFrame) -> DataFrame:
    """data claims_2023; (line 37)"""
    df = claims
    # where ...;
    df = df.where(sas.eq(sas.year(F.col("service_date")), 2023) & sas.gt(F.col("paid"), 10))
    # half = 'H1';
    df = df.withColumn("half", F.lit("H1"))
    # if month(service_date) > 6 then half = 'H2';
    df = df.withColumn(
        "half", F.when(sas.gt(sas.month(F.col("service_date")), 6), "H2").otherwise(F.col("half"))
    )
    return df.select("claim_id", "provider", "service_date", "paid", "half")


def build_report_2023(claims_2023: DataFrame) -> DataFrame:
    """proc means data=claims_2023 nway noprint; (line 44)"""
    df = claims_2023
    #   ! PROC MEANS leaves out rows where provider is missing.
    df = df.where(F.col("provider") != "")
    return (
        df.groupBy("provider")
        .agg(
            F.lit(1.0).alias("_type_"),
            F.count(F.lit(1)).cast("double").alias("_freq_"),
            F.sum("paid").alias("paid_2023"),
            F.count("paid").cast("double").alias("claims_2023"),
        )
        .select("provider", "paid_2023", "claims_2023")
    )


def build_claims_2024(claims: DataFrame) -> DataFrame:
    """data claims_2024; (line 50)"""
    df = claims
    # where ...;
    df = df.where(sas.eq(sas.year(F.col("service_date")), 2024) & sas.gt(F.col("paid"), 10))
    # half = 'H1';
    df = df.withColumn("half", F.lit("H1"))
    # if month(service_date) > 6 then half = 'H2';
    df = df.withColumn(
        "half", F.when(sas.gt(sas.month(F.col("service_date")), 6), "H2").otherwise(F.col("half"))
    )
    return df.select("claim_id", "provider", "service_date", "paid", "half")


def build_report_2024(claims_2024: DataFrame) -> DataFrame:
    """proc means data=claims_2024 nway noprint; (line 57)"""
    df = claims_2024
    #   ! PROC MEANS leaves out rows where provider is missing.
    df = df.where(F.col("provider") != "")
    return (
        df.groupBy("provider")
        .agg(
            F.lit(1.0).alias("_type_"),
            F.count(F.lit(1)).cast("double").alias("_freq_"),
            F.sum("paid").alias("paid_2024"),
            F.count("paid").cast("double").alias("claims_2024"),
        )
        .select("provider", "paid_2024", "claims_2024")
    )


def build_report(report_2023: DataFrame, report_2024: DataFrame) -> DataFrame:
    """data report; (line 64)"""
    df = sas.lookup({"_in1": report_2023, "_in2": report_2024}, ["provider"])
    # change = paid_2024 - paid_2023;
    df = df.withColumn("change", F.col("paid_2024") - F.col("paid_2023"))
    return df.select("provider", "paid_2023", "claims_2023", "paid_2024", "claims_2024", "change")


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    claims = sas.prepare(tables["claims"], ["claim_id", "provider", "service_date", "paid"])
    claims_2023 = build_claims_2023(claims)
    report_2023 = build_report_2023(claims_2023)
    claims_2024 = build_claims_2024(claims)
    report_2024 = build_report_2024(claims_2024)
    report = build_report(report_2023, report_2024)
    return {
        "claims_2023": sas.finish(
            claims_2023, ["claim_id", "provider", "service_date", "paid", "half"], dates=["service_date"]
        ),
        "report_2023": sas.finish(report_2023, ["provider", "paid_2023", "claims_2023"]),
        "claims_2024": sas.finish(
            claims_2024, ["claim_id", "provider", "service_date", "paid", "half"], dates=["service_date"]
        ),
        "report_2024": sas.finish(report_2024, ["provider", "paid_2024", "claims_2024"]),
        "report": sas.finish(
            report, ["provider", "paid_2023", "claims_2023", "paid_2024", "claims_2024", "change"]
        ),
    }
