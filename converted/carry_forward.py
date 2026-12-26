"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_filled(labs: DataFrame) -> DataFrame:
    """data filled; (line 9)"""
    df = sas.edges(labs, ["patient_id"], order=["patient_id", "taken", "_seq"])
    # if first.patient_id then do;
    #     last_result = .;
    #     last_unit = '';
    #   end;
    #   (the window functions below start again for every patient_id)
    # if result ne . then last_result = result;
    by_patient_id = sas.group(["patient_id"], ["taken", "_seq"])
    df = df.withColumn(
        "last_result",
        sas.last_known(F.col("result").isNotNull(), F.col("result"), by_patient_id, start=sas.missing()),
    )
    # if unit ne '' then last_unit = unit;
    df = df.withColumn(
        "last_unit", sas.last_known(F.col("unit") != "", F.col("unit"), by_patient_id, start=F.lit(""))
    )
    # estimated = (result = . and last_result ne .);
    df = df.withColumn("estimated", sas.num(F.col("result").isNull() & F.col("last_result").isNotNull()))
    return df.select("last_unit", "patient_id", "taken", "result", "unit", "last_result", "estimated")


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    labs = sas.prepare(tables["labs"], ["patient_id", "taken", "result", "unit"], numbered=True)
    # PROC SORT labs by patient_id taken: no work here, later steps apply the order.
    filled = build_filled(labs)
    return {
        "filled": sas.finish(
            filled,
            ["last_unit", "patient_id", "taken", "result", "unit", "last_result", "estimated"],
            dates=["taken"],
        ),
    }
