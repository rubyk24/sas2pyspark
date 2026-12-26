"""The tables a program starts from. SAS programs do not describe them, so a comment does:

/* input claims: claim_id $6 key, member_id $4, service_date date9., paid 8 */
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from .errors import Unsupported
from .layout import Column, Columns

DATE_FORMATS = ("date", "yymmdd", "mmddyy", "ddmmyy", "yymmddn")


@dataclass
class Input:
    columns: Columns
    key: list[str] = field(default_factory=list)  # never the same twice


def is_date(fmt: str | None) -> bool:
    return bool(fmt) and fmt.split(".")[0].rstrip("0123456789") in DATE_FORMATS


def inputs_of(source: str) -> dict[str, Input]:
    found: dict[str, Input] = {}
    for name, text in re.findall(r"/\*\s*input\s+([\w.]+)\s*:(.*?)\*/", source, re.S | re.I):
        given = Input({})
        for part in text.replace("\n", " ").split(","):
            words = part.lower().split()
            if not words:
                raise Unsupported(f"the description of the input {name}")
            column, form = words[0], words[1] if len(words) > 1 else "8"
            if form.startswith("$"):
                given.columns[column] = Column(True, int(form[1:].rstrip(".")))
            else:
                given.columns[column] = Column(False, 8, form if "." in form else None)
            if "key" in words[2:]:
                given.key.append(column)
        found[name.lower()] = given
    return found
