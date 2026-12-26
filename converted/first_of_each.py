"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_by_age(addresses: DataFrame) -> DataFrame:
    """proc sort data=addresses(where=(city ne '')) out=by_age; (line 5)"""
    return addresses.where(F.col("city") != "")


def build_addresses_now(by_age: DataFrame) -> DataFrame:
    """proc sort data=by_age out=addresses_now nodupkey; (line 9)"""
    return sas.first_of_each(by_age, ["member_id"], order=["updated desc", "_seq"])


def build_dropped(by_age: DataFrame) -> DataFrame:
    """data dropped; (line 13)"""
    df = sas.edges(by_age, ["member_id"], order=["member_id", "updated desc", "_seq"])
    # if not first.member_id;
    df = df.where(~F.col("first_member_id"))
    return df.select("member_id", "city", "updated")


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    addresses = sas.prepare(tables["addresses"], ["member_id", "city", "updated"], numbered=True)
    by_age = build_by_age(addresses)
    addresses_now = build_addresses_now(by_age)
    dropped = build_dropped(by_age)
    return {
        "by_age": sas.finish(by_age, ["member_id", "city", "updated"], dates=["updated"]),
        "addresses_now": sas.finish(addresses_now, ["member_id", "city", "updated"], dates=["updated"]),
        "dropped": sas.finish(dropped, ["member_id", "city", "updated"], dates=["updated"]),
    }
