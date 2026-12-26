"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_monthly_costs(costs: DataFrame) -> DataFrame:
    """data monthly_costs; (line 4)"""
    df = costs
    m_vars = ["m1", "m2", "m3", "m4", "m5", "m6"]
    share_vars = ["share1", "share2", "share3", "share4", "share5", "share6"]
    # empty = nmiss(of m1-m6);
    df = df.withColumn("empty", sas.count_missing(*[F.col(v) for v in m_vars]))
    # total = sum(of m{*});
    df = df.withColumn("total", sas.add(*[F.col(v) for v in m_vars]))
    # highest = 0;
    df = df.withColumn("highest", F.lit(0.0))
    # best_month = .;
    df = df.withColumn("best_month", sas.missing())
    # do i = 1 to dim(m);
    for i in range(1, 7):
        # if m{i} = . then m{i} = 0;
        df = df.withColumn(
            m_vars[i - 1], F.when(F.col(m_vars[i - 1]).isNull(), 0.0).otherwise(F.col(m_vars[i - 1]))
        )
        # if m{i} > highest then do;
        #       highest = m{i};
        #       best_month = i;
        #     end;
        line14 = sas.gt(F.col(m_vars[i - 1]), F.col("highest"))
        df = df.withColumns(
            {
                "highest": F.when(line14, F.col(m_vars[i - 1])).otherwise(F.col("highest")),
                "best_month": F.when(line14, float(i)).otherwise(F.col("best_month")),
            }
        )
    # do i = 1 to 6;
    df = df.withColumns({v: sas.missing() for v in share_vars})
    for i in range(1, 7):
        # if total > 0 then share{i} = round(m{i} / total, 0.001);
        df = df.withColumn(
            share_vars[i - 1],
            F.when(
                sas.gt(F.col("total"), 0),
                sas.round_to(sas.divide(F.col(m_vars[i - 1]), F.col("total")), 0.001),
            ).otherwise(F.col(share_vars[i - 1])),
        )
    return df.select(
        "member_id",
        "m1",
        "m2",
        "m3",
        "m4",
        "m5",
        "m6",
        "share1",
        "share2",
        "share3",
        "share4",
        "share5",
        "share6",
        "empty",
        "total",
        "highest",
        "best_month",
    )


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    costs = sas.prepare(tables["costs"], ["member_id", "m1", "m2", "m3", "m4", "m5", "m6"])
    monthly_costs = build_monthly_costs(costs)
    return {
        "monthly_costs": sas.finish(
            monthly_costs,
            [
                "member_id",
                "m1",
                "m2",
                "m3",
                "m4",
                "m5",
                "m6",
                "share1",
                "share2",
                "share3",
                "share4",
                "share5",
                "share6",
                "empty",
                "total",
                "highest",
                "best_month",
            ],
        ),
    }
