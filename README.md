# sas2pyspark

[![tests](https://github.com/rubyk24/sas2pyspark/actions/workflows/tests.yml/badge.svg)](https://github.com/rubyk24/sas2pyspark/actions/workflows/tests.yml)

Converts SAS programs to **PySpark that a person can read**, and then **proves row by row that both give the same answer**. What it cannot convert stays open, with the line and the reason. An AI agent or a person can fill the gap, and has to pass the same proof.

**[See 26 programs side by side →](https://rubyk24.github.io/sas2pyspark/)**

[![Page with a quick conversion and the rows that prove it wrong](docs/page.png)](https://rubyk24.github.io/sas2pyspark/)

## Why a proof?

Because a conversion can look right, run, and be wrong. `MERGE` with `BY` is usually rewritten as a join:

```sas
data side_by_side;
  merge visits drugs;
  by member_id;
run;
```

The prover runs both versions on difficult data and cuts it down until only the rows are left that show the difference:

```text
visits:                               drugs:
  member_id  visit_date  clinic         member_id  drug  days
  'A4'       2023-02-28  'a.b'          'A4'       'B1'  9
  'A4'       2023-11-08  ' lead'        'A4'       'B2'  .

SAS makes side_by_side:                       The join makes:
  'A4'  2023-02-28  'a.b'    'B1'  9            'A4'  2023-02-28  'a.b'    'B1'  9
  'A4'  2023-11-08  ' lead'  'B2'  .          > 'A4'  2023-02-28  'a.b'    'B2'  .
                                              > 'A4'  2023-11-08  ' lead'  'B1'  9
                                                'A4'  2023-11-08  ' lead'  'B2'  .
```

SAS walks down both lists together, a join makes every combination. The page shows [seven more](https://rubyk24.github.io/sas2pyspark/) of these, all of them conversions that people really write.

## What comes out

```sas
data running_totals;
  set claims;  by member_id;
  if first.member_id then total = 0;
  total + paid;
  if paid < 100 then size = 'small'; else size = 'large';
run;
```

```python
def build_running_totals(claims: DataFrame) -> DataFrame:
    """data running_totals; (line 4)"""
    df = sas.edges(claims, ["member_id"], order=["member_id", "service_date", "_seq"])
    # if first.member_id then total = 0;
    #   (the window functions below start again for every member_id)
    # total + paid;
    by_member_id = sas.group(["member_id"], ["service_date", "_seq"])
    df = df.withColumn("total", sas.running_sum(F.col("paid"), by_member_id))
    # if paid < 100 then size = 'small'; else size = 'large';
    #   ! A missing paid counts as smaller, so it is included here.
    df = df.withColumn("size", F.when(sas.lt(F.col("paid"), 100), "small").otherwise("large"))
    return df.select("member_id", "service_date", "paid", "total", "size")
```

One function per step, the original statement above each line, and a `!` where SAS and Spark think differently. `sas` is [one small module](src/sas2pyspark/semantics.py) that names those differences, so they are easy to find and easy to remove later.

## How it works

```mermaid
flowchart TB
  P[SAS program] --> T[macro step and parser]
  T --> Q{what is carried<br>from row to row?}
  Q -- nothing --> A[columns or a join]
  Q -- "a total, the last value" --> B[window function]
  Q -- anything else --> C[fold over the rows<br>of a group]
  Q -- the rules give up --> D[Claude or a person]
  A & B & C & D --> S[[the conversion, in Spark]]
  T --> E[[the original, in a small<br>SAS engine in plain Python]]
  X[(data around the values<br>the program compares with)] --> S & E
  S & E --> V{every row<br>the same?}
  V -- no --> Z[the smallest input<br>that shows it]
  Z -.-> D
```

- [How a DATA step becomes Spark](docs/how-it-decides.md): why `RETAIN` does not have to mean "row by row", and what happens when it does.
- [Where SAS and Spark think differently](docs/where-they-differ.md): the list to have at hand during a migration.

## Try it

You need [uv](https://docs.astral.sh/uv/) and Java 17 or newer.

```bash
uv sync
uv run sas2pyspark convert programs/coverage_periods.sas
uv run sas2pyspark prove programs/coverage_periods.sas
uv run sas2pyspark prove programs/side_by_side.sas --code programs/first_try/side_by_side.py
```

For your own programs, describe the tables they start from in a comment, then get a page about the whole folder:

```sas
/* input claims: claim_id $6 key, member_id $4, service_date date9., paid 8 */
```

```bash
uv run sas2pyspark report my_programs -o report.html
```

## How far can you trust it?

- **26 programs**, each on 200 data sets: 377,641 result rows compared, no difference. The converted code is in [`converted/`](converted).
- **132 small programs** for the corners of the language, and 134 expressions on a grid of awkward values, such as leap days and numbers that computers round the wrong way.
- **Two real programs of the US government**, the ones that read the public Medicare training files. Their macros write 312 and 104 steps, and every step converts. On the real files, 297,663 rows came out the same. `make cms` repeats this.
- A third one opens two files in the same step. That is too much for the converter, and it says so: 83 of its 104 steps are done, 21 stay open.
- **19 typical mistakes**, built into the Spark side [one at a time](tests/test_sabotage.py): a comparison that forgets missing values, a merge turned into a join, text that is not cut. The prover notices every one of them.

What the proof cannot tell you:

- **It was never compared with a licensed SAS.** The reference engine follows the documentation. Where the documentation is not clear, it refuses instead of guessing.
- **Both sides share one parser.** A statement that is read wrongly is wrong twice, and the two would still agree. That happened once, with a `FORMAT` statement. The parser has its own tests for that reason.
- **It is a test and no mathematical proof.** The data is built around the values a program compares with, which finds mistakes fast, but a rare case can be missed.

A small confession: in two of the example programs, the tool warned that a text would be cut to one character. It was right. I had written `last_unit = ''` first, and that is what sets the length.

## The agent

```bash
uv sync --extra agent
ant auth login   # or set ANTHROPIC_API_KEY, ant CLI: https://platform.claude.com/docs/en/cli-sdks-libraries/cli/quickstart
uv run sas2pyspark agent programs/instalments.sas
```

The rules leave some steps open, such as `DO WHILE` and `PROC TRANSPOSE`. Claude then gets the step, the tables around it and an example, and writes the function. The prover decides. If it fails, the next request contains the smallest input that shows the mistake, and after four tries the step is left to you.

Code from a model runs on your machine, so [it is checked first](src/sas2pyspark/agent.py): it may build Spark expressions, and nothing else. No files, no network, no UDFs.

I have not published a success rate. The loop is tested with written answers, right and wrong, but measuring it properly costs API credits. The agent uses Claude Opus 5.6, which needs an account with 30-day data retention. It sends the program text and invented rows, never your data.

## What it understands

| | Converted | Left open |
|---|---|---|
| DATA step | `SET`, `MERGE`, `BY`, `first.`/`last.`, `RETAIN`, sum statement, `LAG`, arrays, `DO` loops, `SELECT`, `OUTPUT`, `DELETE`, `END=`, `IN=`, data set options, `INFILE` for delimited files | `DO WHILE`, `CALL` routines, hash objects, several `SET` statements, `MERGE` without `BY` |
| Procedures | `SORT` (`NODUPKEY`), `MEANS`/`SUMMARY`, `FORMAT`, `SQL` (`CREATE TABLE ... AS SELECT`) | `TRANSPOSE` and all others |
| Macros | variables, `%macro`, `%do`, `%if`, `%eval`, the usual text functions | `%sysfunc`, `CALL SYMPUT` |
| Functions | about 45, for numbers, text and dates | the rest, by name |

A numeric variable with `LENGTH` below 8 keeps its full precision here, which SAS would cut.

Code under the [MIT licence](LICENSE). SAS is a trademark of SAS Institute Inc., which has nothing to do with this project.
