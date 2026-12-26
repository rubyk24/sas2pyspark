# How a DATA step becomes Spark

A DATA step reads like a loop: one row, then the next. Spark has no "next row". The easy way out is to run a
Python loop for every group. It always works, it is slow, and nobody likes to maintain it. So the question is:
does this step really need the row before?

## Follow the values, not the keywords

`RETAIN` says that a variable keeps its value. It does not say that anybody looks at it. In this step nothing is
carried, although it says `RETAIN`:

```sas
retain k;
k = x;
```

So the converter does not look at keywords. It follows every value through the statements and asks: can something
from the previous row reach a result? [`flow.py`](../src/sas2pyspark/flow.py) does this with a small analysis that
goes through all branches, and also asks a second question: is there a point where nothing from before matters any
more? At `if first.member_id then total = 0;` there is, so the rows of each member can be handled on their own, on
different machines.

## Four translations, from simple to general

**Columns.** Nothing is carried. Every statement becomes an expression.

**Join.** A `MERGE` is a join if only one side can repeat a key and no variable is on both sides. The converter knows
this from the program itself: from a `NODUPKEY`, an `if last.x`, a `GROUP BY`, or a key in the input description.
That key is checked when the program runs. In all other cases it uses `sas.merge`, which walks through both sides
together as SAS does.

**Window functions.** Many carried values have a known shape:

| In the program | In Spark |
|---|---|
| `total + paid;` | a running sum that skips missing amounts |
| `total = total + paid;` | a running sum that one missing amount spoils |
| `highest = max(highest, paid);` | a running maximum |
| `if code ne '' then last_code = code;` | the last value that was set |
| `gap = start - last_end; last_end = end;` | the value of the row before |
| `x = lag(y);` that runs for every row | the value of the row before |

**Fold.** Some values fit no window function. What is left of a deductible depends on what was paid on every bill
before, and what was paid depends on what was left. Then the rows of a group are collected in order and folded into
one state with `F.aggregate`:

```python
def each_row(r: sas.Row) -> None:
    # open = 1500 - used;
    r.open = 1500 - r.used
    # member_pays = min(allowed, open);
    r.member_pays = sas.least(r.allowed, r.open)
    # used = used + member_pays;
    r.used = r.used + r.member_pays
    r.output("shared", None, "member_id", "allowed", "used", "member_pays")
```

It reads like the original, but it is no Python loop. The function runs once, to build an expression, and the work
stays inside Spark. There was one difficulty: every value is an expression made of earlier expressions, and copying
them into each other makes them grow without limit. So from time to time the values so far are bound to one name.
`sas.fold` does that by running the function again and letting it continue from the bound values.

The price: all rows of one group have to fit into memory, and very long groups are slow.

## Where the order goes

SAS tables have an order, Spark tables do not. `PROC SORT` therefore becomes a comment. The converter remembers
which order the rows would have, and uses it in the steps that depend on it. If two rows are equal in all sort
columns, SAS keeps them as they were in the file. To get that right, the row number travels along in a hidden column
`_seq`, but only through the steps where a later step needs it.

A value that is carried across the whole table, without any group, needs one order over everything. One machine has
to do that, and the converter says so.
