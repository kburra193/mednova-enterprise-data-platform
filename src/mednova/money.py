"""Money is held as integer cents, so no floating point rounding can creep in."""

from decimal import Decimal


def to_text(cents: int) -> str:
    sign = "-" if cents < 0 else ""
    whole, fraction = divmod(abs(cents), 100)
    return f"{sign}{whole}.{fraction:02d}"


def to_cents(text: str) -> int:
    return int(Decimal(text).scaleb(2))
