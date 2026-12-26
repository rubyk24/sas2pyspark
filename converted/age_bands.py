"""Converted from SAS by sas2pyspark."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def format_band(x: Column) -> Column:
    """PROC FORMAT band"""
    return (
        F.when(sas.between(x, 0, 18, open_high=True), "child")
        .when(sas.between(x, 18, 65), "adult")
        .when(sas.between(x, 65, 120, open_low=True), "senior")
        .otherwise("unknown")
    )


def format_region(x: Column) -> Column:
    """PROC FORMAT $region"""
    return (
        F.when(x == "CA", "West")
        .when(x == "OR", "West")
        .when(x == "WA", "West")
        .when(x == "NY", "East")
        .when(x == "NJ", "East")
        .otherwise("Other")
    )


def build_age_bands(members: DataFrame) -> DataFrame:
    """data age_bands; (line 10)"""
    df = members
    # band = put(age, band.);
    df = df.withColumn("band", format_band(F.col("age")))
    # region = put(state, $region.);
    df = df.withColumn("region", format_region(F.col("state")))
    # select (region);
    #     when ('West') rate = 1.1;
    #     when ('East') rate = 1.2;
    #     otherwise rate = 1;
    #   end;
    df = df.withColumn(
        "rate", F.when(F.col("region") == "West", 1.1).when(F.col("region") == "East", 1.2).otherwise(1.0)
    )
    # if band in ('adult', 'senior') then premium = round(100 * rate + age, 0.5);
    df = df.withColumn(
        "premium",
        F.when(F.col("band").isin("adult", "senior"), sas.round_to(100 * F.col("rate") + F.col("age"), 0.5)),
    )
    return df.select("member_id", "age", "state", "band", "region", "rate", "premium")


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    members = sas.prepare(tables["members"], ["member_id", "age", "state"])
    age_bands = build_age_bands(members)
    return {
        "age_bands": sas.finish(
            age_bands, ["member_id", "age", "state", "band", "region", "rate", "premium"]
        ),
    }
