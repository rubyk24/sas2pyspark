"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_bills_by_year(bills: DataFrame) -> DataFrame:
    """data bills_by_year; (line 5)"""
    df = bills
    # year = year(service_date);
    df = df.withColumn("year", sas.year(F.col("service_date")))
    return df.select("member_id", "service_date", "allowed", "year", "_seq")


def build_shared(bills_by_year: DataFrame) -> DataFrame:
    """data shared; (line 14)"""
    df = sas.edges(bills_by_year, ["member_id", "year"], order=["member_id", "year", "service_date", "_seq"])

    def each_row(r: sas.Row) -> None:
        # if first.year then used = 0;
        r.used = F.when(r.first_year, 0.0).otherwise(r.used)
        # open = 1500 - used;
        r.open = 1500 - r.used
        # member_pays = min(allowed, open);
        r.member_pays = sas.least(r.allowed, r.open)
        # if member_pays < 0 then member_pays = 0;
        #   ! A missing member_pays counts as smaller, so it is included here.
        r.member_pays = F.when(sas.lt(r.member_pays, 0), 0.0).otherwise(r.member_pays)
        # used = used + member_pays;
        r.used = r.used + r.member_pays
        # insurer_pays = round((allowed - member_pays) * 0.8, 0.01);
        r.insurer_pays = sas.round_to((r.allowed - r.member_pays) * 0.8, 0.01)
        # if used >= 1500 then done = 'Y';
        #   else done = 'N';
        r.done = F.when(sas.ge(r.used, 1500), "Y").otherwise("N")
        r.output(
            "shared",
            None,
            "member_id",
            "service_date",
            "allowed",
            "year",
            "used",
            "open",
            "member_pays",
            "insurer_pays",
            "done",
        )

    rows = sas.fold(
        df,
        keys=["member_id", "year"],
        order=["service_date", "_seq"],
        start={"used": sas.missing()},
        results={
            "shared": {
                "member_id": "string",
                "service_date": "double",
                "allowed": "double",
                "year": "double",
                "used": "double",
                "open": "double",
                "member_pays": "double",
                "insurer_pays": "double",
                "done": "string",
            }
        },
        each_row=each_row,
    )
    return rows["shared"].select(
        "member_id", "service_date", "allowed", "year", "used", "open", "member_pays", "insurer_pays", "done"
    )


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    bills = sas.prepare(tables["bills"], ["member_id", "service_date", "allowed"], numbered=True)
    bills_by_year = build_bills_by_year(bills)
    # PROC SORT bills_by_year by member_id year service_date: no work here, later steps apply the order.
    shared = build_shared(bills_by_year)
    return {
        "bills_by_year": sas.finish(
            bills_by_year, ["member_id", "service_date", "allowed", "year"], dates=["service_date"]
        ),
        "shared": sas.finish(
            shared,
            [
                "member_id",
                "service_date",
                "allowed",
                "year",
                "used",
                "open",
                "member_pays",
                "insurer_pays",
                "done",
            ],
            dates=["service_date"],
        ),
    }
