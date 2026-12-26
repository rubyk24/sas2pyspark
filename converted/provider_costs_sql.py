"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_provider_costs(claims: DataFrame, providers: DataFrame) -> DataFrame:
    """create table provider_costs as select c.provider, coalesce(p.name, 'unknown' ...; (line 7)"""
    df = claims.alias("c")
    #   ! Rows without a key match each other, as they do in SAS.
    df = df.join(providers.alias("p"), F.col("c.provider") == F.col("p.provider"), "left")
    #   ! A missing paid counts as smaller, so it is included here.
    df = df.where(sas.lt(F.col("c.paid"), 5000))
    df = df.groupBy(F.col("c.provider").alias("provider"), sas.text(F.col("p.name")).alias("_k1")).agg(
        sas.first_filled(sas.text(F.col("p.name")), F.lit("unknown")).alias("name"),
        F.count(F.lit(1)).cast("double").alias("claims"),
        F.count_distinct(F.when(F.col("c.code") != "", F.col("c.code"))).cast("double").alias("codes"),
        F.sum(F.col("c.paid")).alias("paid"),
        F.avg(F.col("c.paid")).alias("average"),
        (F.max(F.col("c.paid")) - F.min(F.col("c.paid"))).alias("spread"),
        (sas.gt(F.count(F.lit(1)).cast("double"), 1)).alias("_keep"),
    )
    df = df.where("_keep")
    df = df.select("provider", "name", "claims", "codes", "paid", "average", "spread")
    return df


def build_areas(providers: DataFrame) -> DataFrame:
    """create table areas as select distinct area, case when area in ('A1', 'B1') t ...; (line 21)"""
    df = providers
    df = df.select(
        "area",
        F.when(F.col("area").isin("A1", "B1"), "north")
        .when(F.col("area") == "", "none")
        .otherwise("south")
        .alias("region"),
    )
    df = df.distinct()
    return df


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    claims = sas.prepare(tables["claims"], ["claim_id", "provider", "paid", "code"])
    providers = sas.prepare(tables["providers"], ["provider", "name", "area"])
    provider_costs = build_provider_costs(claims, providers)
    areas = build_areas(providers)
    return {
        "provider_costs": sas.finish(
            provider_costs, ["provider", "name", "claims", "codes", "paid", "average", "spread"]
        ),
        "areas": sas.finish(areas, ["area", "region"]),
    }
