"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_messy_text(raw: DataFrame) -> DataFrame:
    """data messy_text; (line 5)"""
    df = raw
    # amount = input(amount_text, comma10.);
    df = df.withColumn("amount", sas.read_number(F.col("amount_text"), commas=True))
    # plain = input(amount_text, 10.);
    df = df.withColumn("plain", sas.read_number(F.col("amount_text")))
    # day = input(day_text, yymmdd10.);
    df = df.withColumn("day", sas.read_date(F.col("day_text"), "yyyy-M-d", "yyyyMMdd"))
    # other_day = input(us_date, mmddyy10.);
    df = df.withColumn("other_day", sas.read_date(F.col("us_date"), "M/d/yyyy", "MMddyyyy"))
    # if missing(amount) and not missing(amount_text) then bad = 1;
    #   else bad = 0;
    df = df.withColumn(
        "bad", F.when(F.col("amount").isNull() & (F.col("amount_text") != ""), 1.0).otherwise(0.0)
    )
    # padded = put(row_id, z6.);
    df = df.withColumn("padded", sas.put_zeros(F.col("row_id"), 6))
    # shown = put(amount, 12.2);
    df = df.withColumn("shown", sas.put_number(F.col("amount"), 12, 2))
    # number = input(code, 4.) + 1;
    df = df.withColumn("number", sas.read_number(F.col("code")) + 1)
    return df.select(
        "row_id",
        "amount_text",
        "day_text",
        "us_date",
        "code",
        "amount",
        "plain",
        "day",
        "other_day",
        "bad",
        "padded",
        "shown",
        "number",
    )


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    raw = sas.prepare(tables["raw"], ["row_id", "amount_text", "day_text", "us_date", "code"])
    messy_text = build_messy_text(raw)
    return {
        "messy_text": sas.finish(
            messy_text,
            [
                "row_id",
                "amount_text",
                "day_text",
                "us_date",
                "code",
                "amount",
                "plain",
                "day",
                "other_day",
                "bad",
                "padded",
                "shown",
                "number",
            ],
            dates=["day", "other_day"],
        ),
    }
