# Where SAS and Spark think differently

These are the differences this project had to deal with. Each one can change results without any error.

| | SAS | Spark | Here |
|---|---|---|---|
| **Missing in a comparison** | A missing number is smaller than all others. `paid < 100` is true for it | `NULL < 100` is neither true nor false, the row falls out | `sas.lt` |
| **Missing equals missing** | True, also in joins | `NULL = NULL` matches nothing | `sas.eq` |
| **Missing in a sum** | `total + x;` and `sum(a, b)` skip it, `a + b` does not | `a + b` is NULL, a window sum over nothing is NULL and not 0 | `sas.plus`, `sas.add`, `sas.running_sum` |
| **Missing groups** | `PROC MEANS` leaves out rows where a `CLASS` variable is missing, also from the grand total | `NULL` is a group | a filter in front |
| **`MERGE`** | Walks down both sides together. The shorter side repeats its last row, and a shared variable takes the value that was read last | A join makes every combination | `sas.merge` |
| **A changed value in a `MERGE`** | A variable from the "one" side is read once per group. A change stays for the next rows: 2, 4, 8 | Every row starts from the original value | refused, with the line |
| **`LAG`** | The value from the last time this line *ran*. Inside an `IF` that is not the row before | `lag()` is the row before | fold |
| **The order of equal rows** | As in the file, always | Any, and different tomorrow | `_seq` |
| **The length of text** | Set by the first value. `size = 'S'` first, and `'Large'` becomes `'L'` | No limit | cut, with a warning |
| **Blanks** | A text variable is filled up to its length, which shows in `a \|\| b` | No blanks | `sas.pad` |
| **`TRIM('')`** | One blank | Nothing | `sas.trim` |
| **`SUBSTR(x, 1, 0)`** | The whole text | Nothing | `sas.substr` |
| **Rounding** | Halves go away from zero, and 2.675 becomes 2.68 | `round()` agrees for decimals, `bround()` does not, and 2.675 is really 2.67499... | `sas.round_to` |
| **`INT(2.9999999999999996)`** | 3, numbers very close to a whole one are treated as whole | 2 | `sas.whole` |
| **`INTCK('year', a, b)`** | Counts New Years: 31 December to 1 January is 1 | `months_between` counts time | `sas.intck` |
| **`DO i = 3 TO 1`** | Does not run | `sequence(3, 1)` counts backwards | `sas.counter` |
| **`SELECT id, x, SUM(x)` with `GROUP BY id`** | Puts the total back on every row | An error | a window |
| **`NOT a = b`** | In a DATA step this is `(NOT a) = b`, in `PROC SQL` it is `NOT (a = b)` | `NOT (a = b)` | the parser |

Every line has a test. [`test_sabotage.py`](../tests/test_sabotage.py) goes the other way: it breaks 19 rules of the
Spark side, one at a time, and checks that the prover notices.
