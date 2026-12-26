"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_paid_twice(claims: DataFrame) -> DataFrame:
    """data paid_twice; (line 9)"""
    df = sas.edges(claims, ["member_id"], order=["member_id", "claim_no", "_seq"])

    def each_row(r: sas.Row) -> None:
        # if status = 'PAID' then do;
        if1 = r.status == "PAID"
        r._prev1 = F.when(if1, r._lag1)
        r._lag1 = F.when(if1, r.paid).otherwise(r._lag1)
        # before = lag(paid);
        r.before = F.when(if1, r._prev1)
        # twice = (paid = before and not first.member_id);
        r.twice = F.when(if1, sas.num(sas.eq(r.paid, r.before) & ~r.first_member_id))
        r.output("paid_twice", None, "member_id", "claim_no", "status", "paid", "before", "twice")

    rows = sas.fold(
        df,
        keys=[],
        order=["member_id", "claim_no", "_seq"],
        start={"_lag1": sas.missing()},
        results={
            "paid_twice": {
                "member_id": "string",
                "claim_no": "double",
                "status": "string",
                "paid": "double",
                "before": "double",
                "twice": "double",
            }
        },
        each_row=each_row,
    )
    return rows["paid_twice"].select("member_id", "claim_no", "status", "paid", "before", "twice")


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    claims = sas.prepare(tables["claims"], ["member_id", "claim_no", "status", "paid"], numbered=True)
    # PROC SORT claims by member_id claim_no: no work here, later steps apply the order.
    paid_twice = build_paid_twice(claims)
    return {
        "paid_twice": sas.finish(paid_twice, ["member_id", "claim_no", "status", "paid", "before", "twice"]),
    }
