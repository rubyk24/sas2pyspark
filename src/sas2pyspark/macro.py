"""The SAS macro language: text that writes SAS code.

It runs before anything else and knows nothing about data. `&year` is replaced, `%do` repeats
text, `%if` keeps or drops it. Line numbers of the original program are kept by leaving a
marker in front of every line, so later messages can point at the right place.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from .errors import Unsupported

_NAME = re.compile(r"[A-Za-z_]\w*")
_IGNORED = {"local", "global", "symdel", "put", "sysrput"}


def strip_comments(text: str) -> str:
    """Removes /* ... */ and `* ... ;`, keeping line breaks so that line numbers stay right."""
    out, i, at_start = [], 0, True
    while i < len(text):
        c = text[i]
        if c in "'\"":
            end = text.find(c, i + 1)
            end = len(text) if end < 0 else end + 1
            out.append(text[i:end])
            i, at_start = end, False
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            end = len(text) if end < 0 else end + 2
            out.append("\n" * text.count("\n", i, end) or " ")
            i = end
        elif text.startswith("%*", i) or (c == "*" and at_start):
            end = text.find(";", i)
            end = len(text) if end < 0 else end + 1
            out.append("\n" * text.count("\n", i, end))
            i = end
        else:
            out.append(c)
            if c == ";":
                at_start = True
            elif not c.isspace():
                at_start = False
            i += 1
    return "".join(out)


@dataclass
class _Macro:
    params: list[tuple[str, str]]
    body: str


@dataclass
class Expander:
    variables: dict[str, str] = field(default_factory=dict)
    macros: dict[str, _Macro] = field(default_factory=dict)
    depth: int = 0

    # ---- &variables ------------------------------------------------------------------------
    def resolve(self, text: str) -> str:
        """`&&name&n` needs several passes: && becomes & and the rest is replaced."""
        for _ in range(20):
            if "&" not in text:
                return text

            def one(m: re.Match) -> str:
                if m.group(0) == "&&":
                    return "&"
                value = self.variables.get(m.group(1).lower())
                return m.group(0) if value is None else value

            new = re.sub(r"&&|&([A-Za-z_]\w*)\.?", one, text)
            if new == text:
                return text
            text = new
        return text

    def resolve_code(self, text: str) -> str:
        """Like `resolve`, but leaves text in single quotes alone, as SAS does."""
        parts = re.split(r"('[^']*')", text)
        return "".join(p if p.startswith("'") else self.resolve(p) for p in parts)

    # ---- %eval and friends -----------------------------------------------------------------
    def value(self, text: str) -> str:
        """Resolves variables and macro functions in a value or condition."""
        text = self.resolve(text)
        pattern = re.compile(
            r"%(eval|sysevalf|upcase|lowcase|str|nrstr|quote|trim|left|length|substr|scan)\s*\(", re.I
        )
        while m := pattern.search(text):
            inner, end = _until_close(text, m.end())
            text = text[: m.start()] + self._function(m.group(1).lower(), inner) + text[end:]
        return text

    def _function(self, name: str, inner: str) -> str:
        if name == "eval":
            return str(int(self.number(inner)))
        if name == "sysevalf":
            return f"{self.number(inner):g}"
        if name in ("str", "nrstr", "quote"):
            return inner
        args = [a.strip() for a in self.value(inner).split(",")]
        first = args[0]
        if name == "upcase":
            return first.upper()
        if name == "lowcase":
            return first.lower()
        if name in ("trim", "left"):
            return first.strip()
        if name == "length":
            return str(len(first))
        if name == "substr":
            start = int(self.number(args[1])) - 1
            return first[start : start + int(self.number(args[2]))] if len(args) > 2 else first[start:]
        words = [w for w in re.split(re.escape(args[2]) if len(args) > 2 else r"\s+", first) if w]
        n = int(self.number(args[1]))
        return words[n - 1] if 0 < n <= len(words) else ""

    def number(self, text: str) -> float:
        text = self.value(text).strip()
        if not re.fullmatch(r"[\d.+\-*/() ]+", text):
            raise Unsupported(f"macro arithmetic on {text!r}")
        value = eval(text.replace("/", "//") if "." not in text else text, {"__builtins__": {}})
        return float(value)

    def true(self, text: str) -> bool:
        text = self.value(text).strip()
        for word, combine in ((r"\bor\b|\|", any), (r"\band\b|&", all)):
            parts = re.split(word, text, flags=re.I)
            if len(parts) > 1:
                return combine(self.true(p) for p in parts)
        m = re.fullmatch(r"(.*?)(<=|>=|\^=|~=|<>|=|<|>|\b(?:eq|ne|lt|gt|le|ge)\b)(.*)", text, re.I | re.S)
        if not m:
            return self.number(text) != 0
        a, op, b = m.group(1).strip(), m.group(2).lower(), m.group(3).strip()
        try:
            left, right = float(a), float(b)
        except ValueError:
            left, right = a, b
        op = {
            "eq": "=",
            "ne": "^=",
            "~=": "^=",
            "<>": "^=",
            "lt": "<",
            "gt": ">",
            "le": "<=",
            "ge": ">=",
        }.get(op, op)
        return {
            "=": left == right,
            "^=": left != right,
            "<": left < right,
            ">": left > right,
            "<=": left <= right,
            ">=": left >= right,
        }[op]

    # ---- statements ------------------------------------------------------------------------
    def expand(self, text: str) -> str:
        self.depth += 1
        if self.depth > 40:
            raise Unsupported("macros call each other without end")
        out: list[str] = []
        i = 0
        while i < len(text):
            percent = _next_percent(text, i)
            out.append(self.resolve_code(text[i:percent]))
            if percent >= len(text):
                break
            m = _NAME.match(text, percent + 1)
            word = m.group(0).lower()
            piece, i = self._statement(word, text, percent, m.end())
            out.append(piece)
        self.depth -= 1
        return "".join(out)

    def _statement(self, word: str, text: str, start: int, i: int) -> tuple[str, int]:
        def lines(end: int) -> str:
            return "\n" * text.count("\n", start, end)

        if word in _IGNORED:
            end = _semicolon(text, i)
            return lines(end), end
        if word == "let":
            end = _semicolon(text, i)
            name, _, value = text[i : end - 1].partition("=")
            self.variables[self.resolve(name).strip().lower()] = self.value(value).strip()
            return lines(end), end
        if word == "macro":
            head = _semicolon(text, i)
            m = re.match(r"\s*(\w+)\s*(?:\((.*)\))?", text[i : head - 1], re.S)
            stop = _matching(text, head, "macro", "mend")
            params = []
            for p in filter(None, (p.strip() for p in (m.group(2) or "").split(","))):
                name, _, default = p.partition("=")
                params.append((name.strip().lower(), default.strip()))
            self.macros[m.group(1).lower()] = _Macro(params, text[head : stop[0]])
            return lines(stop[1]), stop[1]
        if word == "if":
            then = re.compile(r"%then\b", re.I).search(text, i)
            if not then:
                raise Unsupported("%if without %then")
            keep = self.true(text[i : then.start()])
            yes, i = _branch(text, then.end())
            no = ""
            other = re.compile(r"\s*%else\b", re.I).match(text, i)
            if other:
                no, i = _branch(text, other.end())
            chosen = yes if keep else no
            return self.expand(chosen), i
        if word == "do":
            head = _semicolon(text, i)
            loop = re.match(
                r"\s*(\w+)\s*=\s*(.*?)\s*%to\s*(.*?)(?:%by\s*(.*?))?\s*$", text[i : head - 1], re.I | re.S
            )
            stop = _matching(text, head, "do", "end")
            body = text[head : stop[0]]
            if not loop:
                if text[i : head - 1].strip():
                    raise Unsupported("%do %while and %do %until")
                return self.expand(body), stop[1]
            first, last = int(self.number(loop.group(2))), int(self.number(loop.group(3)))
            step = int(self.number(loop.group(4))) if loop.group(4) else 1
            pieces = []
            for n in range(first, last + (1 if step > 0 else -1), step):
                self.variables[loop.group(1).lower()] = str(n)
                pieces.append(self.expand(body))
            return "".join(pieces), stop[1]
        if word in self.macros:
            return self._call(self.macros[word], text, i)
        if word in (
            "eval",
            "sysevalf",
            "upcase",
            "lowcase",
            "str",
            "substr",
            "scan",
            "length",
            "trim",
            "left",
            "quote",
            "nrstr",
        ):
            _, end = _until_close(text, text.index("(", i) + 1)
            return self.value(text[start:end]), end
        raise Unsupported(f"macro statement %{word}", text.count("\n", 0, start) + 1)

    def _call(self, macro: _Macro, text: str, i: int) -> tuple[str, int]:
        given: list[str] = []
        opening = re.compile(r"\s*\(").match(text, i)
        if opening and macro.params:
            inner, i = _until_close(text, opening.end())
            given = [self.value(a).strip() for a in _split_commas(inner)]
        ending = re.compile(r"\s*;").match(text, i)
        if ending:
            i = ending.end()
        values = dict(macro.params)
        for position, argument in enumerate(given):
            named = re.match(r"(\w+)\s*=(.*)", argument, re.S)
            if named and named.group(1).lower() in values:
                values[named.group(1).lower()] = named.group(2).strip()
            elif argument and position < len(macro.params):  # an empty place keeps the default
                values[macro.params[position][0]] = argument
        before = {name: self.variables.get(name) for name in values}
        self.variables.update(values)
        result = self.expand(macro.body)
        for name, old in before.items():
            if old is None:
                self.variables.pop(name, None)
            else:
                self.variables[name] = old
        return result, i


def _next_percent(text: str, i: int) -> int:
    while i < len(text):
        if text[i] == "'":
            end = text.find("'", i + 1)
            i = len(text) if end < 0 else end + 1
        elif text[i] == "%" and _NAME.match(text, i + 1):
            return i
        else:
            i += 1
    return i


def _semicolon(text: str, i: int) -> int:
    end = text.find(";", i)
    if end < 0:
        raise Unsupported("a macro statement does not end with ;")
    return end + 1


def _until_close(text: str, i: int) -> tuple[str, int]:
    depth, start = 1, i
    while i < len(text):
        depth += (text[i] == "(") - (text[i] == ")")
        if depth == 0:
            return text[start:i], i + 1
        i += 1
    raise Unsupported("a macro bracket is never closed")


def _split_commas(text: str) -> list[str]:
    parts, depth, start = [], 0, 0
    for i, c in enumerate(text):
        depth += (c == "(") - (c == ")")
        if c == "," and depth == 0:
            parts.append(text[start:i])
            start = i + 1
    return [*parts, text[start:]]


def _matching(text: str, i: int, opener: str, closer: str) -> tuple[int, int]:
    """(start of the closing statement, position after it)"""
    depth = 1
    for m in re.compile(rf"%({opener}|{closer})\b[^;]*;", re.I).finditer(text, i):
        depth += 1 if m.group(1).lower() == opener else -1
        if depth == 0:
            return m.start(), m.end()
    raise Unsupported(f"%{opener} without %{closer}")


def _branch(text: str, i: int) -> tuple[str, int]:
    """What follows %then or %else: a %do block, or everything up to the next semicolon."""
    block = re.compile(r"\s*%do\s*;", re.I).match(text, i)
    if block:
        start, end = _matching(text, block.end(), "do", "end")
        return text[block.end() : start], end
    end = _semicolon(text, i)
    piece = text[i:end]
    is_macro = re.match(r"\s*%\w+", piece)
    return (piece if is_macro else piece[:-1]), end


def expand(program: str) -> str:
    return Expander().expand(strip_comments(program))
