"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_cover(cover: DataFrame) -> DataFrame:
    """proc sort data=cover; (line 6)"""
    return cover.where(F.col("start_date").isNotNull() & sas.le(F.col("start_date"), F.col("end_date")))


def build_coverage_periods(cover: DataFrame) -> DataFrame:
    """data coverage_periods; (line 11)"""
    df = sas.edges(cover, ["member_id"], order=["member_id", "start_date", "end_date", "_seq"])

    def each_row(r: sas.Row) -> None:
        # if first.member_id then do;
        # from_date = start_date;
        r.from_date = F.when(r.first_member_id, r.start_date).otherwise(r.from_date)
        # to_date = end_date;
        r.to_date = F.when(r.first_member_id, r.end_date).otherwise(r.to_date)
        # else if start_date <= to_date + 1 then
        if1 = sas.le(r.start_date, r.to_date + 1)
        # to_date = max(to_date, end_date);
        r.to_date = F.when(~r.first_member_id & if1, sas.greatest(r.to_date, r.end_date)).otherwise(r.to_date)
        # else
        # output;
        r.output("coverage_periods", ~r.first_member_id & ~if1, "member_id", "from_date", "to_date")
        # from_date = start_date;
        r.from_date = F.when(~r.first_member_id & ~if1, r.start_date).otherwise(r.from_date)
        # to_date = end_date;
        r.to_date = F.when(~r.first_member_id & ~if1, r.end_date).otherwise(r.to_date)
        # if last.member_id then output;
        r.output("coverage_periods", r.last_member_id, "member_id", "from_date", "to_date")

    rows = sas.fold(
        df,
        keys=["member_id"],
        order=["start_date", "end_date", "_seq"],
        start={"from_date": sas.missing(), "to_date": sas.missing()},
        results={"coverage_periods": {"member_id": "string", "from_date": "double", "to_date": "double"}},
        each_row=each_row,
    )
    return rows["coverage_periods"].select("member_id", "from_date", "to_date")


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    cover = sas.prepare(tables["cover"], ["member_id", "start_date", "end_date"], numbered=True)
    cover = build_cover(cover)
    coverage_periods = build_coverage_periods(cover)
    return {
        "coverage_periods": sas.finish(
            coverage_periods, ["member_id", "from_date", "to_date"], dates=["from_date", "to_date"]
        ),
    }
