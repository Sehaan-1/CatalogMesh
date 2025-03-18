"""Pharmacy catalog contracts — version 1.

Partner-facing shape: dosage is a free-text string (``"500mg"``) and the
controlled schedule is a loose string — both pattern-validated here so the v2
structuring upcast stays total (see docs/my-planning/002).
"""

import re
from datetime import date
from decimal import Decimal
from typing import Self

from pydantic import Field, field_validator, model_validator

from catalogmesh.contracts.base import CanonicalModel, Money

# Normalized v1 dosage: "<positive number><unit>" with no interior whitespace.
DOSAGE_PATTERN = re.compile(r"(?P<amount>[0-9]+(?:\.[0-9]+)?)(?P<unit>mg|mcg|g|ml|iu)")
SCHEDULE_PATTERN = re.compile(r"C-(?:II|III|IV|V|I)")

# Epoch-shaped dates (1970-01-01) almost always mean a partner timestamp bug,
# not a real expiry; floor rejects them at the boundary instead of downstream.
_MIN_EXPIRY = date(2000, 1, 1)


def normalize_dosage(value: str) -> str:
    """Lowercase, strip interior space between number and unit (``"500 mg"``)."""
    collapsed = re.sub(r"(?<=[0-9])\s+(?=[a-z])", "", value.strip().lower())
    match = DOSAGE_PATTERN.fullmatch(collapsed)
    if match is None:
        raise ValueError(
            f"dosage must look like '<amount><unit>' with unit in mg|mcg|g|ml|iu, got {value!r}"
        )
    if Decimal(match.group("amount")) <= 0:
        raise ValueError(f"dosage amount must be > 0, got {value!r}")
    return collapsed


class BatchV1(CanonicalModel):
    batch_number: str = Field(min_length=1)
    expiry_date: date
    manufactured_on: date | None = None
    quantity: int = Field(ge=0)

    @model_validator(mode="after")
    def _check_expiry(self) -> Self:
        if self.expiry_date < _MIN_EXPIRY:
            raise ValueError(
                f"expiry_date {self.expiry_date.isoformat()} is before 2000-01-01 "
                "(likely an epoch/datetime bug at the partner)"
            )
        if self.manufactured_on is not None and self.expiry_date <= self.manufactured_on:
            raise ValueError("expiry_date must be after manufactured_on")
        return self


class ComplianceV1(CanonicalModel):
    controlled_schedule: str | None = None

    @field_validator("controlled_schedule")
    @classmethod
    def _normalize_schedule(cls, value: str | None) -> str | None:
        if value is None:
            return None
        normalized = re.sub(r"\s+", "", value.upper())
        if not SCHEDULE_PATTERN.fullmatch(normalized):
            raise ValueError(f"controlled_schedule must be one of C-I..C-V, got {value!r}")
        return normalized


class PharmacyItemV1(CanonicalModel):
    product_code: str = Field(min_length=1)
    name: str = Field(min_length=1)
    rx_required: bool
    active_ingredient: str = Field(min_length=1)
    dosage: str = Field(min_length=1)
    price: Money
    batches: list[BatchV1] = Field(default_factory=list)
    compliance: ComplianceV1 | None = None

    @field_validator("dosage")
    @classmethod
    def _validated_dosage(cls, value: str) -> str:
        return normalize_dosage(value)

    @model_validator(mode="after")
    def _unique_batches(self) -> Self:
        numbers = [batch.batch_number for batch in self.batches]
        if len(set(numbers)) != len(numbers):
            raise ValueError("batch_number values must be unique within an item")
        return self
