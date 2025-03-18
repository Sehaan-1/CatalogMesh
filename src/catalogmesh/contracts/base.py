"""Shared primitives for canonical catalog contracts.

Every versioned contract model derives from :class:`CanonicalModel`, which
preserves unknown partner fields (``extra="allow"``) so the schema-gap
profiler can observe them, and is frozen so contracts are immutable values.
"""

import re
from decimal import Decimal
from typing import Annotated

from pydantic import AfterValidator, BaseModel, ConfigDict, Field

_MAX_DECIMAL_PLACES = 4
_GTIN_LENGTHS = (8, 12, 13, 14)
_ASCII_DIGITS = re.compile(r"[0-9]+")


def _check_precision(value: Decimal) -> Decimal:
    """Reject non-finite values and money with more than 4 decimal places.

    4 dp covers per-kg bulk prices; ``inf`` slips past ``ge=0``/``gt=0`` field
    constraints in some pydantic versions, so finiteness is checked here.
    """
    if not value.is_finite():
        raise ValueError("value must be finite")
    exponent = value.as_tuple().exponent
    if isinstance(exponent, int) and exponent < -_MAX_DECIMAL_PLACES:
        raise ValueError(f"value must have at most {_MAX_DECIMAL_PLACES} decimal places")
    return value


Money = Annotated[Decimal, Field(ge=0), AfterValidator(_check_precision)]
"""Non-negative monetary amount (prices, per-kg rates)."""

PriceDelta = Annotated[Decimal, AfterValidator(_check_precision)]
"""Modifier price delta — may be negative (discounts), max 4 dp, finite."""

Strength = Annotated[Decimal, Field(gt=0), AfterValidator(_check_precision)]
"""Positive dosage strength (e.g. 500 mg)."""


def gtin_check_digit(data_digits: str) -> str:
    """GTIN mod-10 check digit: rightmost data digit weighted 3, alternating."""
    total = 0
    for index, char in enumerate(reversed(data_digits)):
        total += int(char) * (3 if index % 2 == 0 else 1)
    return str((10 - total % 10) % 10)


def validate_gtin(value: str) -> str:
    """Validate an EAN/UPC/GTIN identifier (8/12/13/14 digits) incl. check digit."""
    if len(value) not in _GTIN_LENGTHS or not _ASCII_DIGITS.fullmatch(value):
        raise ValueError(
            f"GTIN must be one of lengths {_GTIN_LENGTHS} of ASCII digits, got {value!r}"
        )
    expected = gtin_check_digit(value[:-1])
    if value[-1] != expected:
        raise ValueError(
            f"invalid GTIN check digit for {value!r}: expected {expected}, got {value[-1]}"
        )
    return value


Gtin = Annotated[str, AfterValidator(validate_gtin)]
"""Retail product identifier with a verified check digit; keeps leading zeros."""


class CanonicalModel(BaseModel):
    """Base for all versioned catalog contracts.

    ``extra="allow"``: unknown partner fields ride along through validation and
    upcasts — they are observability data for the schema-gap profiler, never
    inputs to domain logic. ``frozen=True``: contracts are immutable values;
    state changes happen by constructing a new validated instance.
    """

    model_config = ConfigDict(extra="allow", frozen=True, str_strip_whitespace=True)
