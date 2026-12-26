"""Reads SAS code (after the macro step) into the tree. Anything not understood is an error with a
line number: a converter that skips what it does not know is worse than none."""

from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass

from . import macro
from .errors import Unsupported
from .tree import (
    AddTo,
    Agg,
    Assign,
    Binary,
    Call,
    Case,
    Dataset,
    DataStep,
    Delete,
    Edge,
    Expr,
    Format,
    If,
    In,
    Item,
    Join,
    KeepOnlyIf,
    Loop,
    Means,
    Num,
    Output,
    Select,
    Skipped,
    Sort,
    Statement,
    Step,
    Str,
    Transpose,
    Unary,
    Unread,
    ValueFormat,
    Var,
    While,
)  # fmt: skip

EPOCH = dt.date(1960, 1, 1)
_TOKEN = re.compile(
    r"""(?P<space>\s+)
      | (?P<date>'[^']*'[dD]\b|"[^"]*"[dD]\b)
      | (?P<str>'(?:[^']|'')*'|"(?:[^"]|"")*")
      | (?P<num>\d+\.?\d*(?:[eE][+-]?\d+)?|\.\d+)
      | (?P<name>[A-Za-z_]\w*)
      | (?P<op>\*\*|\|\||<=|>=|\^=|~=|<>|><|[-+*/=<>&|^~(){}\[\],;:.$@!%?\#])""",
    re.X,
)
_WORDS = {
    "eq": "=",
    "ne": "^=",
    "lt": "<",
    "le": "<=",
    "gt": ">",
    "ge": ">=",
    "and": "and",
    "or": "or",
    "not": "not",
}
_COMPARE = {"=", "^=", "<", "<=", ">", ">="}
_PRINTING = {"print", "contents", "freq", "univariate", "tabulate", "report", "gplot", "sgplot", "options"}
_AROUND = (
    "title",
    "title1",
    "title2",
    "title3",
    "footnote",
    "options",
    "libname",
    "filename",
    "ods",
    "goptions",
)
_AGGREGATES = {
    "count": "count",
    "n": "count",
    "freq": "count",
    "sum": "sum",
    "avg": "mean",
    "mean": "mean",
    "min": "min",
    "max": "max",
}
FORMAT = re.compile(r"\$?[A-Za-z_]*\w*\.\d*")


@dataclass(frozen=True)
class Token:
    kind: str
    text: str
    line: int
    at: int

    @property
    def low(self) -> str:
        return self.text.lower()


def tokens(code: str) -> list[Token]:
    out, i, line = [], 0, 1
    while i < len(code):
        m = _TOKEN.match(code, i)
        if not m:
            raise Unsupported(f"cannot read {code[i : i + 12]!r}", line)
        if m.lastgroup != "space":
            out.append(Token(m.lastgroup, m.group(), line, i))
        line += m.group().count("\n")
        i = m.end()
    out.append(Token("end", "", line, len(code)))
    return out


class Parser:
    def __init__(self, code: str):
        self.code, self.tokens, self.i = code, tokens(code), 0
        self.sql = False  # PROC SQL has slightly different operators
        self.arrays: dict[str, list[str]] = {}
        self.files: dict[str, str] = {}  # FILENAME: short name → path

    # ---- small helpers ---------------------------------------------------------------------
    @property
    def now(self) -> Token:
        return self.tokens[self.i]

    def peek(self, n: int = 1) -> Token:
        return self.tokens[min(self.i + n, len(self.tokens) - 1)]

    def next(self) -> Token:
        token = self.now
        self.i += 1
        return token

    def at(self, *texts: str) -> bool:
        return self.now.kind in ("name", "op") and self.now.low in texts

    def take(self, *texts: str) -> bool:
        if self.at(*texts):
            self.i += 1
            return True
        return False

    def need(self, text: str) -> Token:
        if not self.at(text):
            raise Unsupported(f"expected {text!r}, found {self.now.text or 'the end'!r}", self.now.line)
        return self.next()

    def name(self) -> str:
        if self.now.kind != "name":
            raise Unsupported(f"expected a name, found {self.now.text!r}", self.now.line)
        return self.next().low

    def name_or_range(self) -> list[str]:
        """x, or x1-x4 written out."""
        first = self.name()
        if not (self.at("-") and self.peek().kind == "name"):
            return [first]
        self.next()
        last = self.name()
        a, b = re.fullmatch(r"(.*?)(\d+)", first), re.fullmatch(r"(.*?)(\d+)", last)
        if not a or not b or a.group(1) != b.group(1):
            raise Unsupported(f"the list {first}-{last}", self.now.line)
        return [f"{a.group(1)}{n}" for n in range(int(a.group(2)), int(b.group(2)) + 1)]

    def names(self) -> list[str]:
        """Names up to something else."""
        out = []
        # `date9.` after a list of names is a format and not another name.
        while (
            self.now.kind == "name" and self.peek().text != "=" and not FORMAT.match(self.code, self.now.at)
        ):
            out += self.name_or_range()
        return out

    def format(self) -> str:
        """date9.  $10.  8.2  are one thing to SAS, but several tokens here."""
        m = FORMAT.match(self.code, self.now.at)
        if not m:
            raise Unsupported(f"expected a format, found {self.now.text!r}", self.now.line)
        while self.now.at < m.end() and self.now.kind != "end":
            self.i += 1
        return m.group().lower()

    def skip_statement(self) -> None:
        while not self.at(";") and self.now.kind != "end":
            self.next()
        self.take(";")

    # ---- expressions -----------------------------------------------------------------------
    def expression(self) -> Expr:
        a = self.conjunction()
        while self.at("or", "|", "!"):
            self.next()
            a = Binary("or", a, self.conjunction())
        return a

    def conjunction(self) -> Expr:
        a = self.negation()
        while self.at("and", "&"):
            self.next()
            a = Binary("and", a, self.negation())
        return a

    def negation(self) -> Expr:
        # In PROC SQL, NOT applies to the whole comparison. In a DATA step it binds tightly.
        if self.sql and self.take("not"):
            return Unary("not", self.negation())
        return self.comparison()

    def comparison(self) -> Expr:
        a = self.joined()
        chain: list[Expr] = []
        while True:
            negate = self.at("not", "^", "~") and self.peek().low in ("in", "between", "like")
            if negate:
                self.next()
            if self.take("in"):
                a = In(a, tuple(self.value_list()))
            elif self.sql and self.take("between"):
                low = self.joined()
                self.need("and")
                a = Binary("and", Binary(">=", a, low), Binary("<=", a, self.joined()))
            elif self.sql and self.take("is"):
                negate = self.take("not")
                if not self.take("null", "missing"):
                    raise Unsupported(f"IS {self.now.text}", self.now.line)
                a = Call("missing", (a,))
            elif (
                (self.now.low in _WORDS and _WORDS[self.now.low] in _COMPARE)
                or self.at("=", "^=", "~=", "<", "<=", ">", ">=")
                or (self.sql and self.at("<>"))
            ):
                word = self.next().low
                op = {"~=": "^=", "<>": "^="}.get(word, _WORDS.get(word, word))
                if self.take(":"):
                    raise Unsupported("the =: (starts with) comparison", self.now.line)
                b = self.joined()
                chain.append(Binary(op, a, b))
                a = b
                continue
            else:
                break
            if negate:
                a = Unary("not", a)
        if chain:  # a < b < c means a < b and b < c
            result = chain[0]
            for link in chain[1:]:
                result = Binary("and", result, link)
            return result
        return a

    def value_list(self) -> list[Expr]:
        self.need("(")
        values: list[Expr] = []
        while not self.take(")"):
            sign = -1 if self.take("-") else 1
            value = self.primary()
            if isinstance(value, Num) and value.value is not None:
                value = Num(sign * value.value)
                if self.take(":"):
                    high = self.primary()
                    values += [Num(float(n)) for n in range(int(value.value), int(high.value) + 1)]
                    self.take(",")
                    continue
            values.append(value)
            self.take(",")
        return values

    def joined(self) -> Expr:
        a = self.sum()
        while self.take("||"):
            a = Binary("||", a, self.sum())
        return a

    def sum(self) -> Expr:
        a = self.product()
        while self.at("+", "-"):
            op = self.next().text
            a = Binary(op, a, self.product())
        return a

    def product(self) -> Expr:
        a = self.prefix()
        while self.at("*", "/"):
            op = self.next().text
            a = Binary(op, a, self.prefix())
        return a

    def prefix(self) -> Expr:
        if self.at("-", "+"):
            op = self.next().text
            x = self.prefix()
            return (
                x
                if op == "+"
                else Num(-x.value)
                if isinstance(x, Num) and x.value is not None
                else Unary("-", x)
            )
        if self.at("not", "^", "~") and not self.sql:
            self.next()
            return Unary("not", self.prefix())
        a = self.primary()
        if self.take("**"):
            return Binary("**", a, self.prefix())
        return a

    def primary(self) -> Expr:
        token = self.next()
        if token.kind == "num":
            return Num(float(token.text))
        if token.kind == "str":
            quote = token.text[0]
            # '' is one blank: SAS has no text without a length.
            return Str(token.text[1:-1].replace(quote * 2, quote) or " ")
        if token.kind == "date":
            day = dt.datetime.strptime(
                token.text[1:-2].strip(), "%d%b%Y" if len(token.text) > 11 else "%d%b%y"
            ).date()
            return Num(float((day - EPOCH).days), (day.year, day.month, day.day))
        if token.text == ".":
            return Num(None)
        if token.text == "(":
            x = self.expression()
            self.need(")")
            return x
        if token.kind == "name":
            name = token.low
            if self.sql and name == "case":
                return self.case()
            if self.sql and name == "calculated":
                return Var(self.name(), "calculated")
            if self.at("("):
                return Item(name, self.index()) if name in self.arrays else self.call(name)
            if self.at("{", "[") and name in self.arrays:
                return Item(name, self.index())
            if self.at(".") and self.peek().kind == "name" and self.peek().at == self.now.at + 1:
                self.next()
                part = self.name()
                return Var(part, name) if self.sql else Edge(name, part)
            return Var(name)
        raise Unsupported(f"unexpected {token.text or 'end of the program'!r}", token.line)

    def index(self) -> Expr:
        close = {"(": ")", "{": "}", "[": "]"}[self.next().text]
        x = self.expression()
        self.need(close)
        return x

    def call(self, name: str) -> Expr:
        line = self.next().line
        if self.sql and name in _AGGREGATES:
            if self.take("*"):
                self.need(")")
                return Agg("count", None)
            distinct = self.take("distinct")
            x = self.expression()
            if self.take(")"):
                return Agg(_AGGREGATES[name], x, distinct)
            args = [x]
            self.need(",")
        else:
            args = []
        if name in ("dim", "hbound") and self.now.low in self.arrays:
            size = len(self.arrays[self.name()])
            self.need(")")
            return Num(float(size))
        while not self.take(")"):
            if name in ("put", "input", "putn", "inputn") and len(args) == 1:
                args.append(Format(self.format()))
            elif self.at("of") and self.peek().kind == "name":
                self.next()
                args += self.of_list()
            else:
                args.append(self.expression())
            if not self.at(")"):
                self.need(",")
        if name == "dif" and len(args) == 1:
            return Binary("-", args[0], Call("lag", tuple(args)))
        if name == "lag" and len(args) != 1:
            raise Unsupported("LAG with more than one argument", line)
        return Call(name, tuple(args))

    def of_list(self) -> list[Expr]:
        """The variables behind OF, as in sum(of m1-m12) or sum(of m{*})."""
        if self.now.low in self.arrays:
            members = self.arrays[self.name()]
            close = {"(": ")", "{": "}", "[": "]"}[self.next().text]
            self.need("*")
            self.need(close)
            return [Var(m) for m in members]
        return [Var(n) for n in self.names()]

    def case(self) -> Case:
        subject = None if self.at("when") else self.expression()
        whens = []
        while self.take("when"):
            test = self.expression()
            self.need("then")
            whens.append((test if subject is None else Binary("=", subject, test), self.expression()))
        other = self.expression() if self.take("else") else None
        self.need("end")
        return Case(tuple(whens), other)

    # ---- data sets -------------------------------------------------------------------------
    def dataset(self) -> Dataset:
        name = self.name()
        if self.at(".") and self.peek().kind == "name":
            self.next()
            library, name = name, self.name()
            if library != "work":
                name = f"{library}.{name}"
        d = Dataset(name)
        if self.take("("):
            while not self.take(")"):
                option = self.name()
                self.need("=")
                if option in ("keep", "drop"):
                    setattr(d, option, self.names())
                elif option == "rename":
                    self.need("(")
                    d.rename = self.renames()
                    self.need(")")
                elif option == "where":
                    self.need("(")
                    d.where = self.expression()
                    self.need(")")
                elif option == "in":
                    d.flag = self.name()
                elif option in ("label", "compress", "index", "sortedby"):
                    self.next()
                else:
                    raise Unsupported(f"data set option {option}=", self.now.line)
        return d

    def renames(self) -> dict[str, str]:
        out = {}
        while self.now.kind == "name":
            old = self.name()
            self.need("=")
            out[old] = self.name()
        return out

    def by_list(self) -> list[tuple[str, bool]]:
        out = []
        while self.now.kind == "name":
            if self.now.low == "descending":
                self.next()
                out.append((self.name(), True))
            else:
                out += [(n, False) for n in [self.name()]]
        return out

    # ---- program ---------------------------------------------------------------------------
    def program(self) -> list[Step]:
        steps: list[Step] = []
        while self.now.kind != "end":
            start = self.now
            if self.take(";") or self.take("run", "quit"):
                continue
            if self.at("filename") and self.peek(2).kind == "str":
                self.next()
                short = self.name()
                self.files[short] = self.next().text.strip("'\"").replace("\\", "/")
                self.skip_statement()
                continue
            if self.at(*_AROUND):
                self.skip_statement()
                continue
            begin = self.i
            try:
                step: Step | list[Step] = self.one_step()
            except Unsupported as e:
                step = self.leave_out(begin, e)
            text = self.code[start.at : self.now.at].strip()
            for one in step if isinstance(step, list) else [step]:
                one.text = one.text or text
                steps.append(one)
        return steps

    def one_step(self) -> Step | list[Step]:
        if self.at("data"):
            return self.data_step()
        if self.at("proc"):
            return self.procedure()
        raise Unsupported(f"the statement {self.now.text!r} outside a step", self.now.line)

    def leave_out(self, begin: int, problem: Unsupported) -> Unread:
        """Goes on behind a step that could not be read."""
        self.i, line = begin, self.tokens[begin].line
        writes = []
        if self.take("data"):
            while self.now.kind == "name":
                try:
                    writes.append(self.dataset().name)
                except Unsupported:
                    break
        self.i = begin + 1
        while self.now.kind != "end":
            starts = self.tokens[self.i - 1].text == ";"
            if starts and self.at("data", "proc"):
                break
            if starts and self.take("run", "quit"):
                self.take(";")
                break
            self.next()
        return Unread(problem, line, [w for w in writes if w != "_null_"])

    def data_step(self) -> DataStep:
        line = self.next().line
        outputs = []
        while not self.at(";"):
            outputs.append(self.dataset())
        self.need(";")
        step = DataStep(outputs, line)
        self.arrays = step.arrays
        while not self.at("run", "data", "proc") and self.now.kind != "end":
            if not self.declaration(step):
                step.body += self.statement()
        if self.take("run"):
            self.need(";")
        return step

    def declaration(self, step: DataStep) -> bool:
        """Statements that describe the step instead of doing something for each row."""
        word, line = self.now.low, self.now.line
        if self.now.kind != "name" or self.peek().text in ("=", "+", "("):
            return False
        if word in ("set", "merge"):
            self.next()
            if step.inputs:
                raise Unsupported("more than one SET or MERGE statement in a step", line)
            if step.body:
                raise Unsupported(f"statements before {word.upper()}", line)
            step.how = word
            while not self.take(";"):
                if self.at("end") and self.peek().text == "=":
                    self.i += 2
                    step.end = self.name()
                elif self.at("nobs", "point", "key", "curobs") and self.peek().text == "=":
                    raise Unsupported(f"{self.now.text}= on SET", line)
                else:
                    step.inputs.append(self.dataset())
            return True
        if word == "infile":
            self.next()
            step.how = "file"
            source = self.next()
            step.file["path"] = self.files.get(source.low, source.text.strip("'\"").replace("\\", "/"))
            while not self.take(";"):
                option = self.name()
                step.file[option] = self.next().text.strip("'\"") if self.take("=") else "yes"
            return True
        if word == "input":
            self.next()
            while not self.take(";"):
                names = self.name_or_range()
                is_text = self.take("$")
                informat = None
                if self.take(":") or (
                    FORMAT.match(self.code, self.now.at)
                    and self.now.kind in ("num", "name")
                    and not self.at(";")
                ):
                    informat = self.format()
                    is_text = is_text or informat.startswith("$")
                step.fields += [(name, is_text, informat) for name in names]
            # The type and informat may also come from LENGTH, ATTRIB or INFORMAT statements.
            step.fields = [
                (n, is_text or step.lengths.get(n, (False, 0))[0], informat or step.informats.get(n))
                for n, is_text, informat in step.fields
            ]
            return True
        if word == "by":
            self.next()
            step.by = self.by_list()
        elif word == "where":
            self.next()
            step.where = self.expression()
        elif word == "retain":
            self.next()
            waiting: list[str] = []
            while not self.at(";"):
                if self.now.kind == "name":
                    waiting += self.names()
                else:
                    value = self.prefix()
                    step.retain.update(dict.fromkeys(waiting, value))
                    waiting = []
            step.retain.update(dict.fromkeys(waiting))
        elif word in ("length", "attrib"):
            self.next()
            self.lengths(step, word)
        elif word in ("format", "informat"):
            self.next()
            while not self.at(";"):
                names = self.names()
                if not names:
                    raise Unsupported(f"{word.upper()} without a variable", line)
                if self.at(";"):  # FORMAT x; takes the format away
                    fmt = ""
                else:
                    fmt = self.format()
                kept = step.formats if word == "format" else step.informats
                kept.update(dict.fromkeys(names, fmt))
        elif word == "label":
            self.skip_statement()
            return True
        elif word in ("keep", "drop"):
            self.next()
            getattr(step, word).extend(self.names())
        elif word == "rename":
            self.next()
            step.rename.update(self.renames())
        elif word == "array":
            self.array(step)
        else:
            return False
        self.need(";")
        return True

    def lengths(self, step: DataStep, word: str) -> None:
        """LENGTH a b $8 c 8;  and  ATTRIB a length=$8 format=$8. b length=8;"""
        while not self.at(";"):
            names = []
            while self.now.kind == "name" and self.peek().text != "=":
                names += self.names() if word == "length" else self.name_or_range()
            if not names:
                raise Unsupported(f"unexpected {self.now.text!r} in {word.upper()}", self.now.line)
            if word == "length":
                is_text = self.take("$")
                step.lengths.update(dict.fromkeys(names, (is_text, int(float(self.next().text)))))
                continue
            while self.now.kind == "name" and self.peek().text == "=":
                option = self.name()
                self.need("=")
                if option == "length":
                    is_text = self.take("$")
                    step.lengths.update(dict.fromkeys(names, (is_text, int(float(self.next().text)))))
                elif option in ("format", "informat"):
                    kept = step.formats if option == "format" else step.informats
                    kept.update(dict.fromkeys(names, self.format()))
                else:
                    self.next()

    def array(self, step: DataStep) -> None:
        self.next()
        name = self.name()
        if not self.at("{", "[", "("):
            raise Unsupported(f"array {name} without a size", self.now.line)
        close = {"(": ")", "{": "}", "[": "]"}[self.next().text]
        size = None if self.take("*") else int(float(self.next().text))
        self.need(close)
        if self.at("$"):
            raise Unsupported("arrays of new text variables", self.now.line)
        members = self.names() or [f"{name}{n + 1}" for n in range(size or 0)]
        if self.at("_temporary_", "("):
            raise Unsupported("temporary arrays and arrays with starting values", self.now.line)
        step.arrays[name] = members

    def statement(self) -> list[Statement]:
        start = self.now
        found = self.one_statement()
        for s in found:
            if not hasattr(s, "source"):  # the original text, for comments in the converted program
                s.source = self.code[start.at : self.tokens[self.i - 1].at + 1]
        return found

    def one_statement(self) -> list[Statement]:
        token = self.now
        line = token.line
        if self.take(";"):
            return []
        if token.kind != "name":
            raise Unsupported(f"unexpected {token.text!r}", line)
        after = self.peek().text
        word = token.low
        if after == "=" or (after in "{[(" and word in self.arrays):
            self.next()
            target = Item(word, self.index()) if word in self.arrays else Var(word)
            self.need("=")
            value = self.expression()
            self.need(";")
            return [Assign(target, value, line)]
        if after == "+":
            self.i += 2
            value = self.expression()
            self.need(";")
            return [AddTo(word, value, line)]
        self.next()
        if word == "if":
            condition = self.expression()
            if self.take(";"):
                return [KeepOnlyIf(condition, line)]
            self.need("then")
            yes = self.statement()
            no = self.statement() if self.take("else") else []
            return [If(condition, yes, no, line)]
        if word == "do":
            return self.do(line)
        if word == "select":
            return self.select_block(line)
        if word == "output":
            targets = [self.dataset().name for _ in iter(lambda: self.at(";"), True)]
            self.need(";")
            return [Output(targets, line)]
        if word == "delete":
            self.need(";")
            return [Delete(line)]
        raise Unsupported(f"the {token.text.upper()} statement", line)

    def block(self) -> list[Statement]:
        body = []
        while not self.at("end"):
            if self.now.kind == "end":
                raise Unsupported("DO without END", self.now.line)
            body += self.statement()
        self.next()
        self.need(";")
        return body

    def do(self, line: int) -> list[Statement]:
        if self.take(";"):
            return self.block()  # a plain DO block is just its statements
        if self.at("while", "until"):
            until = self.next().low == "until"
            self.need("(")
            condition = self.expression()
            self.need(")")
            self.need(";")
            return [While(condition, until, self.block(), line)]
        counter = self.name()
        self.need("=")
        start = self.expression()
        if not self.take("to"):
            raise Unsupported("DO loops over a list of values", line)
        stop = self.expression()
        step = self.expression() if self.take("by") else None
        if self.at("while", "until"):
            raise Unsupported("DO loops that also have WHILE or UNTIL", line)
        self.need(";")
        return [Loop(counter, start, stop, step, self.block(), line)]

    def select_block(self, line: int) -> list[Statement]:
        subject = None
        if self.take("("):
            subject = self.expression()
            self.need(")")
        self.need(";")
        branches, other = [], []
        while not self.take("end"):
            if self.take("otherwise"):
                other = self.statement()
                continue
            at = self.need("when").line
            tests = self.value_list() if subject is not None else [self.primary()]
            condition: Expr | None = None
            for test in tests:
                one = test if subject is None else Binary("=", subject, test)
                condition = one if condition is None else Binary("or", condition, one)
            branches.append((condition, self.statement(), at))
        self.need(";")
        result = other
        for condition, body, at in reversed(branches):
            result = [If(condition, body, result, at)]
        return result

    # ---- procedures ------------------------------------------------------------------------
    def procedure(self) -> Step | list[Step]:
        line = self.next().line
        kind = self.name()
        if kind == "sort":
            return self.sort(line)
        if kind in ("means", "summary"):
            return self.means(line)
        if kind == "transpose":
            return self.transpose(line)
        if kind == "sql":
            return self.sql_block(line)
        if kind == "format":
            return self.value_formats(line)
        if kind in _PRINTING:
            while not self.at("run", "quit", "proc") and self.now.kind != "end":
                if self.at("data") and self.peek().text != "=":
                    break
                if self.at("out") and self.peek().text == "=":
                    raise Unsupported(f"PROC {kind.upper()} that writes a data set", self.now.line)
                self.next()
            return Skipped(f"PROC {kind.upper()}", line)
        raise Unsupported(f"PROC {kind.upper()}", line)

    def options(self) -> dict[str, object]:
        found: dict[str, object] = {}
        while not self.take(";"):
            option = self.name()
            if self.take("="):
                found[option] = self.dataset() if option in ("data", "out") else self.next().low
            else:
                found[option] = True
        return found

    def until_run(self):
        while not self.at("run", "quit", "data", "proc") and self.now.kind != "end":
            if not self.take(";"):
                yield self.next()
        if self.take("run", "quit"):
            self.need(";")

    def sort(self, line: int) -> Sort:
        o = self.options()
        unknown = set(o) - {"data", "out", "nodupkey", "force"}
        if unknown:
            raise Unsupported(f"PROC SORT option {', '.join(sorted(unknown))}", line)
        by: list[tuple[str, bool]] = []
        data = o["data"]
        out = o.get("out") or Dataset(data.name)
        for word in self.until_run():
            if word.low == "by":
                by = self.by_list()
            elif word.low == "where":
                x = self.expression()
                data.where = Binary("and", data.where, x) if data.where else x
            else:
                raise Unsupported(f"{word.text} in PROC SORT", word.line)
        return Sort(data, out, by, "nodupkey" in o, line)

    def means(self, line: int) -> Means:
        o = self.options()
        step = Means(o["data"], line, nway="nway" in o, missing="missing" in o)
        for word in self.until_run():
            if word.low == "class":
                step.classes = self.names()
            elif word.low == "by":
                step.by = self.by_list()
            elif word.low == "var":
                step.vars = self.names()
            elif word.low == "where":
                step.where = self.expression()
            elif word.low.startswith("title"):
                self.next()
            elif word.low == "output":
                self.need("out")
                self.need("=")
                out, stats = self.dataset(), []
                while not self.at(";"):
                    statistic = self.name()
                    chosen = step.vars
                    if self.take("("):
                        chosen = self.names()
                        self.need(")")
                    self.need("=")
                    named = []
                    # In `sum=total n=visits` the second statistic starts at a name followed by = or (.
                    while self.now.kind == "name" and self.peek().text not in ("=", "("):
                        named.append(self.name())
                    named = named or chosen
                    if len(named) != len(chosen):
                        raise Unsupported(f"{len(named)} names for {len(chosen)} variables", word.line)
                    stats += [(statistic, v, n) for v, n in zip(chosen, named, strict=True)]
                step.outputs.append((out, stats))
            else:
                raise Unsupported(f"{word.text} in PROC MEANS", word.line)
        return step if step.outputs else Skipped("PROC MEANS", line)

    def transpose(self, line: int) -> Transpose:
        o = self.options()
        step = Transpose(
            o["data"],
            o.get("out") or Dataset("data1"),
            line,
            prefix=str(o.get("prefix", "")),
            name=str(o.get("name", "_name_")),
        )
        for word in self.until_run():
            if word.low == "by":
                step.by = self.by_list()
            elif word.low == "id":
                step.id = self.name()
            elif word.low == "var":
                step.vars = self.names()
            else:
                raise Unsupported(f"{word.text} in PROC TRANSPOSE", word.line)
        return step

    def value_formats(self, line: int) -> list[Step]:
        self.skip_statement()
        out: list[Step] = []
        for word in self.until_run():
            if word.low != "value":
                raise Unsupported(f"{word.text} in PROC FORMAT", word.line)
            is_text = self.take("$")
            fmt = ValueFormat(self.name(), is_text, [], None, word.line)
            while not self.at(";"):
                if self.take("other"):
                    self.need("=")
                    fmt.other = self.primary().value
                    continue
                pending = []
                while True:
                    low, high, open_low, open_high = self.bound(), None, False, False
                    if self.take("<"):
                        open_low = True
                    if self.take("-"):
                        open_high = self.take("<")
                        high = self.bound()
                    else:
                        high = low
                    pending.append((low, open_low, high, open_high))
                    if not self.take(","):
                        break
                self.need("=")
                label = self.primary().value
                fmt.ranges += [(*p, label) for p in pending]
            out.append(fmt)
        return out

    def bound(self) -> float | str | None:
        if self.take("low", "high"):
            return None
        sign = -1 if self.take("-") else 1
        value = self.primary().value
        return sign * value if isinstance(value, float) else value

    # ---- PROC SQL --------------------------------------------------------------------------
    def sql_block(self, line: int) -> list[Step]:
        self.skip_statement()
        self.sql = True
        steps: list[Step] = []
        try:
            while not self.at("quit", "data", "proc") and self.now.kind != "end":
                if self.take(";"):
                    continue
                start = self.now
                if not self.take("create"):
                    raise Unsupported(
                        f"{start.text.upper()} in PROC SQL (only CREATE TABLE ... AS SELECT)", start.line
                    )
                self.need("table")
                table = self.dataset().name
                self.need("as")
                select = self.select(table, start.line)
                select.text = self.code[start.at : self.now.at].strip()
                steps.append(select)
            if self.take("quit"):
                self.need(";")
        finally:
            self.sql = False
        return steps

    def select(self, table: str, line: int) -> Select:
        self.need("select")
        s = Select(table, [], [], line, distinct=self.take("distinct"))
        while True:
            if self.take("*"):
                s.columns.append((None, None))
            elif self.now.kind == "name" and self.peek().text == "." and self.peek(2).text == "*":
                s.columns.append((None, self.name()))
                self.i += 2
            else:
                x = self.expression()
                alias = self.name() if self.take("as") else x.name if isinstance(x, Var) else None
                if alias is None:
                    raise Unsupported("a calculated column without a name", line)
                if self.at("format", "label", "length"):
                    raise Unsupported(f"column attribute {self.now.text}", self.now.line)
                s.columns.append((x, alias))
            if not self.take(","):
                break
        self.need("from")
        how = "from"
        while True:
            dataset = self.dataset()
            stop = (
                "on",
                "where",
                "group",
                "order",
                "having",
                "left",
                "right",
                "full",
                "inner",
                "join",
                ",",
                ";",
            )
            alias = dataset.name
            if self.take("as") or not self.at(*stop):
                alias = self.name()
            on = self.expression() if self.take("on") else None
            s.joins.append(Join(dataset, alias, how, on))
            if self.at("left", "right", "full", "inner", "join"):
                how = "inner" if self.at("join") else self.next().low
                self.take("outer")
                self.need("join")
            elif self.at(","):
                raise Unsupported("joining tables with a comma; write INNER JOIN ... ON", self.now.line)
            else:
                break
        if self.take("where"):
            s.where = self.expression()
        if self.take("group"):
            self.need("by")
            s.group = [self.expression()]
            while self.take(","):
                s.group.append(self.expression())
        if self.take("having"):
            s.having = self.expression()
        if self.take("order"):
            self.need("by")
            while True:
                x = self.expression()
                s.order.append((x, self.take("desc")))
                self.take("asc")
                if not self.take(","):
                    break
        self.need(";")
        return s


def parse(program: str) -> list[Step]:
    """The whole way from source text to steps."""
    return Parser(macro.expand(program)).program()
