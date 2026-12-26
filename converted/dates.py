"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_dates(visits: DataFrame) -> DataFrame:
    """data dates; (line 5)"""
    df = visits
    # waited = seen - booked;
    df = df.withColumn("waited", F.col("seen") - F.col("booked"))
    # weeks = intck('week', booked, seen);
    df = df.withColumn("weeks", sas.intck("week", F.col("booked"), F.col("seen")))
    # years = intck('year', birth_date, seen);
    df = df.withColumn("years", sas.intck("year", F.col("birth_date"), F.col("seen")))
    # age = int((seen - birth_date) / 365.25);
    df = df.withColumn("age", sas.whole((F.col("seen") - F.col("birth_date")) / 365.25))
    # month_end = intnx('month', seen, 0, 'e');
    df = df.withColumn("month_end", sas.intnx("month", F.col("seen"), 0, "e"))
    # next_quarter = intnx('qtr', seen, 1);
    df = df.withColumn("next_quarter", sas.intnx("qtr", F.col("seen"), 1))
    # same_day = intnx('month', seen, 1, 's');
    df = df.withColumn("same_day", sas.intnx("month", F.col("seen"), 1, "s"))
    # weekend = weekday(seen) in (1, 7);
    df = df.withColumn("weekend", sas.num(sas.one_of(sas.weekday(F.col("seen")), 1, 7)))
    # label_text = put(seen, yymmdd10.) || '/' || put(seen, date9.);
    df = df.withColumn(
        "label_text",
        F.rtrim(
            F.concat(
                sas.put_date(F.col("seen"), "yymmdd10", 10),
                F.lit("/"),
                sas.put_date(F.col("seen"), "date9", 9),
            )
        ),
    )
    # if seen >= '01JAN2024'd then period = put(seen, monyy7.);
    #   else period = 'before';
    df = df.withColumn(
        "period",
        F.when(
            sas.ge(F.col("seen"), sas.date(2024, 1, 1)), sas.put_date(F.col("seen"), "monyy7", 7)
        ).otherwise("before"),
    )
    # day_one = mdy(month(seen), 1, year(seen));
    df = df.withColumn("day_one", sas.mdy(sas.month(F.col("seen")), 1, sas.year(F.col("seen"))))
    return df.select(
        "visit_id",
        "birth_date",
        "booked",
        "seen",
        "waited",
        "weeks",
        "years",
        "age",
        "month_end",
        "next_quarter",
        "same_day",
        "weekend",
        "label_text",
        "period",
        "day_one",
    )


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    visits = sas.prepare(tables["visits"], ["visit_id", "birth_date", "booked", "seen"])
    dates = build_dates(visits)
    return {
        "dates": sas.finish(
            dates,
            [
                "visit_id",
                "birth_date",
                "booked",
                "seen",
                "waited",
                "weeks",
                "years",
                "age",
                "month_end",
                "next_quarter",
                "same_day",
                "weekend",
                "label_text",
                "period",
                "day_one",
            ],
            dates=["birth_date", "booked", "seen", "month_end", "next_quarter", "same_day", "day_one"],
        ),
    }
