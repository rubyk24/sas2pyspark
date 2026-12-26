"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_readmissions(stays: DataFrame) -> DataFrame:
    """data readmissions; (line 9)"""
    df = sas.edges(stays, ["patient_id"], order=["patient_id", "start_date", "end_date", "_seq"])
    # if first.patient_id then do;
    #     last_out = .;
    #     last_place = '';
    #     episode = 0;
    #   end;
    #   (the window functions below start again for every patient_id)
    # last_out still has its value from the row before
    by_patient_id = sas.group(["patient_id"], ["start_date", "end_date", "_seq"])
    df = df.withColumn("last_out", sas.previous(F.col("end_date"), by_patient_id))
    # gap = start_date - last_out;
    df = df.withColumn("gap", F.col("start_date") - F.col("last_out"))
    # back = (gap ne . and gap <= 30);
    df = df.withColumn("back", sas.num(F.col("gap").isNotNull() & sas.le(F.col("gap"), 30)))
    # last_place still has its value from the row before
    df = df.withColumn("last_place", sas.text(sas.previous(F.col("hospital"), by_patient_id)))
    # moved = (back and hospital ne last_place);
    df = df.withColumn("moved", sas.num(sas.true(F.col("back")) & (F.col("hospital") != F.col("last_place"))))
    # if not back then episode + 1;
    df = df.withColumn(
        "episode", sas.running_sum(F.when(~sas.true(F.col("back")), F.lit(1.0)), by_patient_id)
    )
    # last_out = end_date;
    df = df.withColumn("last_out", F.col("end_date"))
    # last_place = hospital;
    df = df.withColumn("last_place", F.col("hospital"))
    return df.select(
        "last_place",
        "patient_id",
        "start_date",
        "end_date",
        "hospital",
        "last_out",
        "episode",
        "gap",
        "back",
        "moved",
    )


def build_by_hospital(readmissions: DataFrame) -> DataFrame:
    """create table by_hospital as select hospital, count(*) as stays, sum(back) as ...; (line 29)"""
    df = readmissions
    df = df.groupBy("hospital").agg(
        F.count(F.lit(1)).cast("double").alias("stays"),
        F.sum(F.col("back")).alias("returned"),
        F.avg(F.col("back")).alias("rate"),
    )
    df = df.select("hospital", "stays", "returned", "rate")
    return df


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    stays = sas.prepare(tables["stays"], ["patient_id", "start_date", "end_date", "hospital"], numbered=True)
    # PROC SORT stays by patient_id start_date end_date: no work here, later steps apply the order.
    readmissions = build_readmissions(stays)
    by_hospital = build_by_hospital(readmissions)
    return {
        "readmissions": sas.finish(
            readmissions,
            [
                "last_place",
                "patient_id",
                "start_date",
                "end_date",
                "hospital",
                "last_out",
                "episode",
                "gap",
                "back",
                "moved",
            ],
            dates=["start_date", "end_date", "last_out"],
        ),
        "by_hospital": sas.finish(by_hospital, ["hospital", "stays", "returned", "rate"]),
    }
