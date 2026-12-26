"""One error type for "this part of SAS is not supported", always with the line it is on."""


class Unsupported(Exception):
    """The program uses something this tool does not convert. Raised instead of guessing."""

    def __init__(self, what: str, line: int | None = None):
        self.what, self.line = what, line
        super().__init__(f"line {line}: {what}" if line else what)
