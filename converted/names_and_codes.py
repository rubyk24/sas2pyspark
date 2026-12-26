"""Converted from SAS by sas2pyspark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sas2pyspark import semantics as sas


def build_names_and_codes(people: DataFrame) -> DataFrame:
    """data names_and_codes; (line 5)"""
    df = people
    # last_name = scan(full_name, 1, ',');
    df = df.withColumn("last_name", F.rtrim(sas.scan(F.col("full_name"), 1, ",")))
    # first_name = left(scan(full_name, 2, ','));
    df = df.withColumn("first_name", F.rtrim(F.ltrim(sas.scan(F.col("full_name"), 2, ","))))
    # initials = upcase(substr(first_name, 1, 1)) || upcase(substr(last_name, 1, 1));
    df = df.withColumn(
        "initials",
        F.rtrim(
            F.concat(
                F.upper(F.substring(sas.pad(F.col("first_name"), 20), 1, 1)),
                F.upper(F.substring(F.col("last_name"), 1, 1)),
            )
        ),
    )
    # clean = compress(code, '-. ');
    df = df.withColumn("clean", sas.compress(F.col("code"), "-. "))
    # area = substr(code, 1, 2);
    df = df.withColumn("area", F.rtrim(F.substring(F.col("code"), 1, 2)))
    # rest = substr(code, 3);
    df = df.withColumn("rest", F.rtrim(sas.substr(F.col("code"), 3)))
    # glued = city || '|' || code;
    df = df.withColumn("glued", F.rtrim(F.concat(sas.pad(F.col("city"), 8), F.lit("|"), F.col("code"))))
    # tidy = trim(city) || '|' || strip(code);
    df = df.withColumn("tidy", F.rtrim(F.concat(sas.trim(F.col("city")), F.lit("|"), F.trim(F.col("code")))))
    # tag = catx('-', city, area, person_id);
    #   ! Longer text is cut: tag has length 24.
    df = df.withColumn(
        "tag", sas.fit(sas.join_text("-", F.col("city"), F.col("area"), sas.shown(F.col("person_id"))), 24)
    )
    # dashes = index(code, '-');
    df = df.withColumn("dashes", sas.index(F.col("code"), "-"))
    # size = length(code);
    df = df.withColumn("size", sas.length(F.col("code")))
    # plain = tranwrd(code, '-', '');
    df = df.withColumn("plain", F.rtrim(sas.replace(F.col("code"), "-", " ")))
    # same = lowcase(code) = 'a-b-c';
    df = df.withColumn("same", sas.num(F.lower(F.col("code")) == "a-b-c"))
    return df.select(
        "initials",
        "tag",
        "person_id",
        "full_name",
        "code",
        "city",
        "last_name",
        "first_name",
        "clean",
        "area",
        "rest",
        "glued",
        "tidy",
        "dashes",
        "size",
        "plain",
        "same",
    )


def run(tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The whole program. `tables` holds the data sets it starts from."""
    people = sas.prepare(tables["people"], ["person_id", "full_name", "code", "city"])
    names_and_codes = build_names_and_codes(people)
    return {
        "names_and_codes": sas.finish(
            names_and_codes,
            [
                "initials",
                "tag",
                "person_id",
                "full_name",
                "code",
                "city",
                "last_name",
                "first_name",
                "clean",
                "area",
                "rest",
                "glued",
                "tidy",
                "dashes",
                "size",
                "plain",
                "same",
            ],
        ),
    }
