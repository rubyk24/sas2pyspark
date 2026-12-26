"""What SAS means, in Spark. Converted programs import this module as `sas`.

It names every place where the two disagree, so a converted program stays short and a reviewer
can see where care was needed:

* A missing number is smaller than every other number, and equal to another missing number.
  In Spark a comparison with NULL is neither true nor false, and the row quietly disappears.
* Missing text is an empty string, never NULL. A text variable is filled up with blanks to its
  length, which shows when it is joined with ||.
* Rows have an order. Spark tables do not, so where the order matters it is carried in `_seq`.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Sequence
from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession, Window, WindowSpec
from pyspark.sql import functions as F

SEQ = "_seq"
DELIMITERS = " .<(+&!$*);^-/,%|"
_EPOCH = "1960-01-01"
_EXACT = "decimal(30,10)"

Order = Sequence[str]  # "name" or "name desc"


# ---- tables in and out ---------------------------------------------------------------------
def prepare(df: DataFrame, columns: Sequence[str] = (), numbered: bool = False) -> DataFrame:
    """Makes any Spark table behave like a SAS data set: lower-case names, numbers as double,
    dates as days since 1960 and no NULL text. `numbered` adds the row order as `_seq`, unless
    the table already brings one."""
    have = {name.lower(): (name, kind) for name, kind in df.dtypes}
    out = []
    for low in columns or [n for n in have if n != SEQ]:
        name, kind = have[low]
        c = F.col(f"`{name}`")
        if kind == "string":
            c = F.coalesce(F.rtrim(c), F.lit(""))
        elif kind == "date":
            c = days(c)
        else:
            c = c.cast("double")
        out.append(c.alias(low))
    if numbered:
        out.append(F.col(SEQ) if SEQ in have else F.monotonically_increasing_id().alias(SEQ))
    return df.select(*out)


def finish(df: DataFrame, columns: Sequence[str], dates: Sequence[str] = ()) -> DataFrame:
    """The result as a normal Spark table: only its own columns, and real dates."""
    return df.select(*[day_of(F.col(c)).alias(c) if c in dates else F.col(c) for c in columns])


# ---- comparing -----------------------------------------------------------------------------
def _col(x) -> Column:
    return x if isinstance(x, Column) else F.lit(float(x) if isinstance(x, int) else x)


def missing() -> Column:
    """The missing number, a dot in SAS."""
    return F.lit(None).cast("double")


def date(year: int, month: int, day: int) -> float:
    """'01JAN2024'd: SAS counts the days since 1 January 1960."""
    return float((dt.date(year, month, day) - dt.date(1960, 1, 1)).days)


def eq(a, b) -> Column:
    return _col(a).eqNullSafe(_col(b))


def ne(a, b) -> Column:
    return ~eq(a, b)


def lt(a, b) -> Column:
    a, b = _col(a), _col(b)
    return F.coalesce(a < b, a.isNull() & b.isNotNull())


def gt(a, b) -> Column:
    return lt(b, a)


def le(a, b) -> Column:
    return ~lt(b, a)


def ge(a, b) -> Column:
    return ~lt(a, b)


def one_of(x: Column, *values: float) -> Column:
    """IN with numbers. Never NULL, also when x is missing."""
    return F.coalesce(x.isin(*[float(v) for v in values]), F.lit(False))


def true(x) -> Column:
    """A number as a condition: missing and zero are false."""
    return F.coalesce(_col(x) != 0, F.lit(False))


def num(condition: Column) -> Column:
    """A condition as a number."""
    return F.when(condition, F.lit(1.0)).otherwise(F.lit(0.0))


def text(x: Column) -> Column:
    """Text that may come from the side of an outer join that had no match."""
    return F.coalesce(x, F.lit(""))


# ---- numbers -------------------------------------------------------------------------------
def divide(a, b) -> Column:
    return F.try_divide(_col(a), _col(b))


def power(a, b) -> Column:
    result = F.pow(_col(a), _col(b))
    return F.when(~F.isnan(result) & (F.abs(result) != float("inf")), result)


def add(*xs) -> Column:
    """SUM(): skips missing values, and is missing only if all of them are."""
    xs = [_col(x) for x in xs]
    total = reduce(lambda a, b: a + b, [F.coalesce(x, F.lit(0.0)) for x in xs])
    return F.when(F.coalesce(*xs).isNotNull(), total)


def count(*xs) -> Column:
    return reduce(lambda a, b: a + b, [num(_col(x).isNotNull()) for x in xs])


def count_missing(*xs) -> Column:
    return float(len(xs)) - count(*xs)


def plus(total, x) -> Column:
    """The sum statement, `total + x;`. A missing value on either side counts as zero."""
    return F.coalesce(_col(total), F.lit(0.0)) + F.coalesce(_col(x), F.lit(0.0))


def mean(*xs) -> Column:
    return divide(add(*xs), count(*xs))


def least(*xs) -> Column:
    return F.least(*map(_col, xs)) if len(xs) > 1 else _col(xs[0])


def greatest(*xs) -> Column:
    return F.greatest(*map(_col, xs)) if len(xs) > 1 else _col(xs[0])


def _settle(x: Column) -> Column:
    """SAS treats a number within 1e-12 of a whole number as that whole number."""
    return F.when(F.abs(x - F.rint(x)) < 1e-12, F.rint(x)).otherwise(x)


def floor(x: Column) -> Column:
    return F.floor(_settle(x)).cast("double")


def ceil(x: Column) -> Column:
    return F.ceil(_settle(x)).cast("double")


def whole(x: Column) -> Column:
    """INT(): cuts off the decimals, also for negative numbers."""
    return F.when(x < 0, ceil(x)).otherwise(floor(x))


def round_to(x: Column, unit: float = 1) -> Column:
    """ROUND(): halves go away from zero. Works in decimals, because 2.675 is really 2.67499..."""
    step = F.lit(f"{abs(float(unit)):.10f}").cast("decimal(20,10)")
    return F.signum(x) * (F.round(F.abs(x).cast(_EXACT) / step, 0) * step).cast("double")


def modulo(a, b) -> Column:
    return F.try_mod(_col(a), _col(b))


def exp(x: Column) -> Column:
    return F.when(x < 700, F.exp(x))


def log(x: Column) -> Column:
    return F.when(x > 0, F.ln(x))


def sqrt(x: Column) -> Column:
    return F.when(x >= 0, F.sqrt(x))


# ---- text ----------------------------------------------------------------------------------
def pad(x: Column, length: int) -> Column:
    """A text at its full stored width, as || sees it."""
    return F.rpad(x, length, " ")


def fit(x: Column, length: int) -> Column:
    """Text cut to the length of the variable it is stored in."""
    return F.rtrim(F.substring(x, 1, length))


def trim(x: Column) -> Column:
    """TRIM() inside ||. It leaves one blank of an empty text, unlike STRIP()."""
    return F.when(F.rtrim(x) == "", F.lit(" ")).otherwise(F.rtrim(x))


def substr(x: Column, start, length=None) -> Column:
    """SUBSTR(). A length of zero or less means the rest of the text, not nothing."""
    start = _col(start).cast("int")
    rest = F.length(x)
    size = rest if length is None else _col(length).cast("int")
    return F.when(start >= 1, F.substr(x, start, F.when(size > 0, size).otherwise(rest))).otherwise(F.lit(""))


def scan(x: Column, n, delimiters: str = DELIMITERS) -> Column:
    """The n-th word. Several delimiters in a row count as one; negative n counts from the end."""
    pattern = "[" + "".join("\\" + c for c in delimiters) + "]+"
    words = F.filter(F.split(x, pattern), lambda w: w != "")
    n = _col(n).cast("int")
    return F.when((n != 0) & (F.abs(n) <= F.size(words)), F.try_element_at(words, n)).otherwise(F.lit(""))


def compress(x: Column, chars: str = " ") -> Column:
    return F.translate(x, chars, "")


def replace(x: Column, old: str, new: str) -> Column:
    return F.replace(x, F.lit(old), F.lit(new))


def index(x: Column, part) -> Column:
    return F.instr(x, _col(part)).cast("double")


def length(x: Column) -> Column:
    return F.greatest(F.length(F.rtrim(x)), F.lit(1)).cast("double")


def first_filled(*xs: Column) -> Column:
    """COALESCEC(): the first text that is not blank."""
    return F.coalesce(*[F.when(F.trim(x) != "", x) for x in xs], F.lit(""))


def shown(x: Column) -> Column:
    """A number the way SAS writes it into text: 5, not 5.0."""
    is_whole = (x == F.floor(x)) & (F.abs(x) < 1e12)
    decimals = F.regexp_replace(F.regexp_replace(x.cast(_EXACT).cast("string"), "0+$", ""), r"\.$", "")
    return F.when(x.isNull(), F.lit(".")).when(is_whole, x.cast("bigint").cast("string")).otherwise(decimals)


def join_text(separator: str, *xs: Column) -> Column:
    """CATX(): trims every part and leaves out the blank ones."""
    return F.array_join(F.filter(F.array(*[F.trim(x) for x in xs]), lambda p: p != ""), separator)


# ---- formats -------------------------------------------------------------------------------
PATTERNS = {
    "mmddyy10": "MM/dd/yyyy",
    "ddmmyy10": "dd/MM/yyyy",
    "yymmdd10": "yyyy-MM-dd",
    "yymmddn8": "yyyyMMdd",
    "yymmn6": "yyyyMM",
    "year4": "yyyy",
    "monyy7": "MMMyyyy",
    "date9": "ddMMMyyyy",
    "date7": "ddMMMyy",
}


def put_number(x: Column, width: int, decimals: int = 0) -> Column:
    """The format w.d, on the right side of its width. SAS writes -0.001 as -0.00."""
    rounded = F.round(x.cast(_EXACT), decimals).cast(f"decimal(30,{decimals})")
    sign = F.when((x < 0) & (rounded == 0), F.lit("-")).otherwise(F.lit(""))
    return F.lpad(F.coalesce(F.concat(sign, rounded.cast("string")), F.lit(".")), width, " ")


def put_best(x: Column, width: int) -> Column:
    return F.lpad(shown(x), width, " ")


def put_zeros(x: Column, width: int) -> Column:
    digits = F.when(x.isNotNull(), F.format_string(f"%0{width}d", F.round(x.cast(_EXACT), 0).cast("bigint")))
    return F.lpad(F.coalesce(digits, F.lit(".")), width, " ")


def put_date(x: Column, fmt: str, width: int) -> Column:
    return F.lpad(F.coalesce(F.upper(F.date_format(day_of(x), PATTERNS[fmt])), F.lit(".")), width, " ")


def between(x, low, high, open_low: bool = False, open_high: bool = False) -> Column:
    """One range of a PROC FORMAT. A missing value is in no range."""
    inside = x.isNotNull()
    if low is not None:
        inside = inside & ((x > low) if open_low else (x >= low))
    if high is not None:
        inside = inside & ((x < high) if open_high else (x <= high))
    return F.coalesce(inside, F.lit(False))


def read_number(x: Column, commas: bool = False) -> Column:
    """INPUT() with a number. Text that is not a number becomes missing."""
    tidy = F.trim(F.translate(x, ",$", "") if commas else x)
    return F.when(tidy.rlike(r"^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$"), tidy.try_cast("double"))


def read_date(x: Column, *patterns: str) -> Column:
    tidy = F.initcap(F.trim(x))
    return F.coalesce(*[days(F.try_to_timestamp(tidy, F.lit(p)).cast("date")) for p in patterns])


# ---- dates: days since 1 January 1960 ------------------------------------------------------
def day_of(x: Column) -> Column:
    return F.date_add(F.lit(_EPOCH).cast("date"), F.floor(x).cast("int"))


def days(d: Column) -> Column:
    return F.datediff(d, F.lit(_EPOCH).cast("date")).cast("double")


def year(x: Column) -> Column:
    return F.year(day_of(x)).cast("double")


def month(x: Column) -> Column:
    return F.month(day_of(x)).cast("double")


def day(x: Column) -> Column:
    return F.dayofmonth(day_of(x)).cast("double")


def quarter(x: Column) -> Column:
    return F.quarter(day_of(x)).cast("double")


def weekday(x: Column) -> Column:
    """1 is Sunday, in SAS and in Spark."""
    return F.dayofweek(day_of(x)).cast("double")


def mdy(m, d, y) -> Column:
    parts = [_col(p).cast("int") for p in (y, m, d)]
    return days(F.try_make_timestamp(*parts, F.lit(0), F.lit(0), F.lit(0)).cast("date"))


def _boundaries(interval: str, x: Column) -> Column:
    d = day_of(x)
    match interval:
        case "day":
            return F.floor(x)
        case "week":
            return F.floor((F.floor(x) + 5) / 7)  # 3 January 1960 was a Sunday
        case "month":
            return F.year(d) * 12 + F.month(d)
        case "qtr":
            return F.year(d) * 4 + F.quarter(d)
        case "year":
            return F.year(d)
    raise ValueError(interval)


def intck(interval: str, a: Column, b: Column) -> Column:
    """INTCK(): how many boundaries lie between two dates. From 31 December to 1 January is one year."""
    return (_boundaries(interval, b) - _boundaries(interval, a)).cast("double")


def intnx(interval: str, x: Column, n, alignment: str = "b") -> Column:
    """INTNX(): moves a date by whole intervals, to the beginning, the end or the same day."""
    n, d = _col(n).cast("int"), day_of(x)
    if interval == "day":
        return days(F.date_add(d, n))
    if interval == "week":
        start = F.date_add(F.date_sub(d, F.dayofweek(d) - 1), n * 7)
        return days(start if alignment == "b" else F.date_add(start, 6))
    months = {"month": 1, "qtr": 3, "year": 12}[interval]
    if alignment == "s":
        return days(F.add_months(d, n * months))
    unit = {"month": "month", "qtr": "quarter", "year": "year"}[interval]
    start = F.add_months(F.trunc(d, unit), n * months)
    return days(start if alignment == "b" else F.date_sub(F.add_months(start, months), 1))


# ---- rows in order -------------------------------------------------------------------------
def by(order: Order) -> list[Column]:
    """Sort columns, with missing values first as SAS has them (and last when descending)."""
    return [
        F.col(o.removesuffix(" desc")).desc_nulls_last()
        if o.endswith(" desc")
        else F.col(o).asc_nulls_first()
        for o in order
    ]


def group(keys: Sequence[str], order: Order):
    """The rows of one BY group, up to and including the current row."""
    window = Window.partitionBy(*[F.col(k) for k in keys]) if keys else Window.partitionBy(F.lit(0))
    return window.orderBy(*by(order)).rowsBetween(Window.unboundedPreceding, Window.currentRow)


def every(*keys: Column) -> WindowSpec:
    """All rows with the same keys, or the whole table."""
    return Window.partitionBy(*(keys or [F.lit(0)]))


def edges(df: DataFrame, keys: Order, order: Order) -> DataFrame:
    """Adds first_x and last_x for every BY variable x, looking at the rows in the given order."""
    names = [k.removesuffix(" desc") for k in keys]
    flags = {}
    for i, name in enumerate(names):
        w = Window.partitionBy(*names[: i + 1]).orderBy(*by(order))
        flags[f"first_{name}"] = F.row_number().over(w) == 1
        flags[f"last_{name}"] = F.lead(F.lit(1)).over(w).isNull()
    return df.withColumns(flags)


def previous(x: Column, window) -> Column:
    """LAG() that is executed for every row: the value of the row before."""
    return F.lag(x).over(window.rowsBetween(-1, -1))


def running_sum(x: Column, window, start: float = 0.0) -> Column:
    """`total + x;` skips missing values. The total starts again in every group."""
    return start + F.coalesce(F.sum(x).over(window), F.lit(0.0))


def running_total(x: Column, window, start: float = 0.0, when: Column | None = None) -> Column:
    """`total = total + x;` with RETAIN. Unlike the sum statement, one missing value makes the
    total missing for the rest of the group."""
    counts = F.lit(True) if when is None else when
    spoiled = F.coalesce(F.max(counts & x.isNull()).over(window), F.lit(False))
    return F.when(~spoiled, running_sum(F.when(counts, x), window, start))


def running_max(x: Column, window, start: Column) -> Column:
    return F.greatest(start, F.max(x).over(window))


def running_min(x: Column, window, start: Column) -> Column:
    return F.least(start, F.min(x).over(window))


def last_known(condition: Column, x: Column, window, start: Column) -> Column:
    """A RETAIN variable that is only set on some rows: the value from the last such row. The
    struct keeps the difference between "not set" and "set to missing"."""
    found = F.last(F.when(condition, F.struct(x.alias("v"))), ignorenulls=True).over(window)
    return F.when(found.isNull(), start).otherwise(found["v"])


def row_number(order: Order) -> Column:
    """_N_, the number of the row. Needs one order over the whole table."""
    return F.row_number().over(Window.partitionBy(F.lit(0)).orderBy(*by(order))).cast("double")


def is_last(order: Order) -> Column:
    """END=: true on the very last row."""
    return F.lead(F.lit(1)).over(Window.partitionBy(F.lit(0)).orderBy(*by(order))).isNull()


def place(order: Order) -> Column:
    """Several sort columns packed into one value that sorts the same way."""
    parts = []
    for name in order:
        if name.endswith(" desc"):
            c = F.col(name.removesuffix(" desc"))
            parts += [c.isNull(), -c]
        else:
            parts.append(F.col(name))
    return F.struct(*[p.alias(f"p{i}") for i, p in enumerate(parts)])


def packed(*columns: Column) -> Column:
    """Like `place`, for the order of rows that were written out several times."""
    return F.struct(*[c.alias(f"p{i}") for i, c in enumerate(columns)])


def numbered(df: DataFrame) -> DataFrame:
    """Adds a row number to a table that has none, in the order Spark reads it."""
    return df if SEQ in df.columns else df.withColumn(SEQ, F.monotonically_increasing_id())


def renumber(df: DataFrame, order: Order) -> DataFrame:
    """Writes the order of the rows into one number."""
    window = Window.partitionBy(F.lit(0)).orderBy(*by(order))
    return df.withColumn(SEQ, F.row_number().over(window).cast("bigint"))


def first_of_each(df: DataFrame, keys: Sequence[str], order: Order) -> DataFrame:
    """PROC SORT NODUPKEY: the first row of every key stays."""
    place = F.row_number().over(Window.partitionBy(*keys).orderBy(*by(order)))
    return df.withColumn("_place", place).where("_place = 1").drop("_place")


def counter(start, stop, step=1) -> Column:
    """The values of `do i = start to stop by step`. Empty when stop lies before start."""
    start, stop, step = _col(start), _col(stop), _col(step)
    turns = F.floor((stop - start) / step + 1e-9).cast("int")
    return F.when(turns >= 0, F.transform(F.sequence(F.lit(0), turns), lambda k: start + k * step))


def pick(columns: Sequence[Column], index: Column) -> Column:
    """An array element whose index is only known for each row."""
    return F.try_element_at(F.array(*columns), index.cast("int"))


# ---- putting tables together ---------------------------------------------------------------
def stack(*parts: DataFrame) -> DataFrame:
    """SET a b: one data set after the other. A variable that one of them lacks is missing there.
    `_part` says where a row came from."""
    texts = sorted({n for part in parts for n, kind in part.dtypes if kind == "string"})
    marked = [part.withColumn("_part", F.lit(i)) for i, part in enumerate(parts)]
    out = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), marked)
    return out.withColumns({n: text(F.col(n)) for n in texts}) if texts else out


def union(*parts: DataFrame) -> DataFrame:
    """Rows written by several OUTPUT statements."""
    return reduce(DataFrame.unionByName, parts)


def lookup(sides: dict[str, DataFrame], keys: Sequence[str]) -> DataFrame:
    """MERGE with BY when at most one side can have several rows for a key: then it is a join.
    Adds one true/false column per side, like in=."""
    texts = {n for side in sides.values() for n, kind in side.dtypes if kind == "string"}
    marked = [side.withColumn(flag, F.lit(True)) for flag, side in sides.items()]
    out = marked[0]
    for side in marked[1:]:
        left, right = out.alias("l"), side.alias("r")
        same = [F.col(f"l.{k}").eqNullSafe(F.col(f"r.{k}")) for k in keys]
        out = left.join(right, reduce(lambda a, b: a & b, same), "full").select(
            *[F.coalesce(F.col(f"l.{k}"), F.col(f"r.{k}")).alias(k) for k in keys],
            *[F.col(f"l.{c}") for c in out.columns if c not in keys],
            *[F.col(f"r.{c}") for c in side.columns if c not in keys],
        )
    filled = {flag: F.coalesce(F.col(flag), F.lit(False)) for flag in sides}
    return out.withColumns(filled | {n: text(F.col(n)) for n in sorted(texts)})


def merge(sides: dict[str, DataFrame], keys: Sequence[str], orders: Sequence[Order]) -> DataFrame:
    """MERGE with BY, when several sides can have several rows for a key.

    SAS walks through the rows of each side together. It never combines all with all: when one
    side runs out of rows for a key, its last values stay, and where two sides share a variable
    the one that was read last wins. Adds one true/false column per side, like in=.
    """
    marks = [f"_k{n}" for n in range(len(keys))]
    joined = None
    for i, side in enumerate(sides.values()):
        place = F.row_number().over(Window.partitionBy(*keys).orderBy(*by(orders[i])))
        values = [c for c in side.columns if c not in keys and not c.startswith("_")]
        part = side.select(
            *[F.col(k).alias(m) for k, m in zip(keys, marks, strict=True)],
            place.alias("_row"),
            F.struct(F.lit(True).alias("_here"), *values).alias(f"_s{i}"),
        )
        if joined is None:
            joined = part
            continue
        left, right = joined.alias("l"), part.alias("r")
        same = [F.col(f"l.{c}").eqNullSafe(F.col(f"r.{c}")) for c in [*marks, "_row"]]
        joined = left.join(right, reduce(lambda a, b: a & b, same), "full").select(
            *[F.coalesce(F.col(f"l.{c}"), F.col(f"r.{c}")).alias(c) for c in [*marks, "_row"]],
            *[F.col(f"l._s{j}") for j in range(i)],
            F.col(f"r._s{i}"),
        )
    whole_group = Window.partitionBy(*marks)
    so_far = whole_group.orderBy("_row").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    owners: dict[str, list[int]] = {}
    kinds: dict[str, str] = {}
    for i, side in enumerate(sides.values()):
        for name, kind in side.dtypes:
            if name not in keys and not name.startswith("_"):
                owners.setdefault(name, []).append(i)
                kinds[name] = kind
    values = []
    for name, owned in owners.items():
        read_now = [
            F.when(F.col(f"_s{i}._here"), F.struct(F.col(f"_s{i}.{name}").alias("v")))
            for i in reversed(owned)
        ]
        value = F.last(F.coalesce(*read_now), ignorenulls=True).over(so_far)["v"]
        values.append((text(value) if kinds[name] == "string" else value).alias(name))
    flags = [F.max(F.col(f"_s{i}._here")).over(whole_group).isNotNull().alias(f) for i, f in enumerate(sides)]
    return joined.select(
        *[F.col(m).alias(k) for k, m in zip(keys, marks, strict=True)], *values, *flags, "_row"
    )


def with_key(df: DataFrame, keys: Sequence[str]) -> DataFrame:
    """Stops with an error if a key that the program relies on is there twice."""
    copies = F.count(F.lit(1)).over(Window.partitionBy(*keys))
    twice = F.concat(F.lit(f"more than one row for the same {', '.join(keys)}: "), F.concat_ws(", ", *keys))
    checked = F.when(F.col("_copies") > 1, F.raise_error(twice)).otherwise(F.lit(True)).cast("boolean")
    return df.withColumn("_copies", copies).where(checked).drop("_copies")


def one_row() -> DataFrame:
    """A DATA step without input runs once."""
    return SparkSession.active().range(1).select(F.lit(0).cast("bigint").alias(SEQ))


def read_csv(path: str, columns: dict[str, str], header: bool, delimiter: str = ",") -> DataFrame:
    """INFILE and INPUT for a delimited file. A column is "$16" for text of that length, "" for a
    number, or the pattern of a date."""
    schema = ", ".join(f"`{name}` string" for name in columns)
    reader = SparkSession.active().read.schema(schema).option("header", header).option("enforceSchema", True)
    raw = reader.option("sep", delimiter).option("mode", "PERMISSIVE").csv(path)
    out = []
    for name, kind in columns.items():
        c = F.coalesce(F.col(f"`{name}`"), F.lit(""))
        if kind.startswith("$"):
            c = fit(F.trim(c), int(kind[1:]))
        else:
            c = read_date(c, kind) if kind else read_number(c)
        out.append(c.alias(name))
    return raw.select(*out, F.monotonically_increasing_id().alias(SEQ))


def all_levels(df: DataFrame, classes: Sequence[str], aggregates: Sequence[Column]) -> DataFrame:
    """PROC MEANS without NWAY: totals for every combination of the class variables, including the
    grand total. `_type_` says which variables were used."""
    texts = [n for n, kind in df.dtypes if kind == "string" and n in classes]
    top = 2 ** len(classes) - 1
    out = df.cube(*classes).agg((F.lit(top) - F.grouping_id()).cast("double").alias("_type_"), *aggregates)
    return out.withColumns({n: text(F.col(n)) for n in texts}) if texts else out


# ---- row by row ----------------------------------------------------------------------------
class Row:
    """The variables of a DATA step while it runs. Reading gives the current value, writing makes a
    new one, and `output` writes a row, so a converted step reads like the original.

    Every value is an expression. A long chain of them would be copied into each other and grow
    without limit, so from time to time `fold` binds the values so far to one name. To do that it
    runs the same function again and lets it continue from the bound values.
    """

    def __init__(self, start: dict[str, Column], log: list, resume: int, size: int):
        self.__dict__.update(_now=dict(start), _log=log, _resume=resume, _size=size, _at=0)
        self.__dict__.update(_weight=dict.fromkeys(start, 1), _read=0, _bound=None)

    def __getitem__(self, name: str) -> Column:
        self.__dict__["_read"] += self._weight.get(name, 1)
        return self._now[name]

    def __getattr__(self, name: str) -> Column:
        return self[name]

    def __setitem__(self, name: str, value) -> None:
        self._put(name, _col(value))

    def __setattr__(self, name: str, value) -> None:
        self[name] = value

    def _put(self, name: str, value: Column) -> None:
        d = self.__dict__
        weight, d["_read"] = d["_read"] + 1, 0
        if d["_at"] < d["_resume"]:
            value, weight = d["_log"][d["_at"]]
        else:
            d["_log"].append((value, weight))
        d["_at"] += 1
        self._now[name], self._weight[name] = value, weight
        if d["_at"] == d["_resume"] and d["_bound"] is not None:
            self._now.update(d["_bound"])
            self._weight.update(dict.fromkeys(self._now, 1))
        elif d["_at"] > d["_resume"] and sum(self._weight.values()) > self._size + len(self._now):
            raise _Bind(d["_at"], dict(self._now))

    def output(self, name: str, condition: Column | None, *columns: str) -> None:
        """Adds a row to the result, if the condition holds."""
        line = F.array(F.struct(*[self._now[c].alias(c) for c in columns]))
        self.__dict__["_read"] = 0
        longer = F.concat(self._now[name], line)
        self._put(name, longer if condition is None else F.when(condition, longer).otherwise(self._now[name]))


class _Bind(Exception):
    def __init__(self, at: int, values: dict[str, Column]):
        self.at, self.values = at, values


def fold(
    df: DataFrame,
    keys: Sequence[str],
    order: Order,
    start: dict[str, Column],
    results: dict[str, dict[str, str]],
    each_row: Callable[[Row], None],
    size: int = 24,
) -> dict[str, DataFrame]:
    """A DATA step that needs the row before in a way no window function can express.

    The rows of each BY group are collected in order and folded into one state with
    F.aggregate, so all the work stays inside Spark. `start` holds the variables that SAS keeps
    from row to row, `results` the columns and types of every data set that is written.
    """
    columns = [c for c in df.columns if c != SEQ]
    placed = df.withColumn("_place", F.row_number().over(group(keys, order)))
    rows = F.sort_array(F.collect_list(F.struct("_place", *[c for c in columns if c != "_place"])))
    grouped = placed.groupBy(*(keys or [F.lit(0).alias("_all")])).agg(rows.alias("_rows"))
    nothing = {
        name: F.array().cast("array<struct<" + ",".join(f"`{c}`:{t}" for c, t in kinds.items()) + ">>")
        for name, kinds in results.items()
    }
    kept = [*start, *results]

    def step(before: Column, row: Column) -> Column:
        values = {c: row[c] for c in columns} | {name: before[name] for name in kept}
        log: list = []

        def run(resume: int, bound: dict[str, Column] | None) -> Column:
            r = Row(values, log, resume, size)
            r.__dict__["_bound"] = bound
            try:
                each_row(r)
            except _Bind as stop:
                at, names = stop.at, list(stop.values)
                packed = F.struct(*[stop.values[n].alias(n) for n in names])
                nested = F.transform(F.array(packed), lambda b: run(at, {n: b[n] for n in names}))
                return nested[0]
            return F.struct(*[r._now[name].alias(name) for name in kept])

        return run(0, None)

    # `when(true, ...)` tells Spark that a value may become missing later on.
    first = {n: F.when(F.lit(True), v) for n, v in start.items()} | nothing
    folded = grouped.select(
        *keys,
        F.aggregate("_rows", F.struct(*[v.alias(n) for n, v in first.items()]), step).alias("_end"),
    )
    out = {}
    for name in results:
        lines = folded.select(
            *[F.col(k).alias(f"_g{i}") for i, k in enumerate(keys)],
            F.posexplode(f"_end.{name}").alias("_line", "_v"),
        )
        out[name] = lines.select("_v.*", *[f"_g{i}" for i in range(len(keys))], "_line")
    return out
