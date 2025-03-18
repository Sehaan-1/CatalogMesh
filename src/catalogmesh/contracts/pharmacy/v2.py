"""Pharmacy catalog contracts — version 2.

Delta vs v1: free-text ``dosage`` becomes structured ``{strength, unit}`` and
``controlled_schedule`` becomes an enum. Sub-models are v2-local copies on
purpose: a v1 edit must never silently change v2 behavior.
"""

from datetime import date
from enum import StrEnum
from typing import Self

from pydantic import Field, model_validator

from catalogmesh.contracts.base import CanonicalModel, Money, Strength


class DosageUnit(StrEnum):
    MG = "mg"
    MCG = "mcg"
    G = "g"
    ML = "ml"
    IU = "iu"


class ControlledSchedule(StrEnum):
    C_I = "C-I"
    C_II = "C-II"
    C_III = "C-III"
    C_IV = "C-IV"
    C_V = "C-V"


class DosageV2(CanonicalModel):
    strength: Strength
    unit: DosageUnit


class BatchV2(CanonicalModel):
    batch_number: str = Field(min_length=1)
    expiry_date: date
    manufactured_on: date | None = None
    quantity: int = Field(ge=0)

    @model_validator(mode="after")
    def _check_expiry(self) -> Self:
        if self.expiry_date < date(2000, 1, 1):
            raise ValueError(
                f"expiry_date {self.expiry_date.isoformat()} is before 2000-01-01 "
                "(likely an epoch/datetime bug at the partner)"
            )
        if self.manufactured_on is not None and self.expiry_date <= self.manufactured_on:
            raise ValueError("expiry_date must be after manufactured_on")
        return self


class ComplianceV2(CanonicalModel):
    controlled_schedule: ControlledSchedule | None = None


class PharmacyItemV2(CanonicalModel):
    product_code: str = Field(min_length=1)
    name: str = Field(min_length=1)
    rx_required: bool
    active_ingredient: str = Field(min_length=1)
    dosage: DosageV2
    price: Money
    batches: list[BatchV2] = Field(default_factory=list)
    compliance: ComplianceV2 | None = None

    @model_validator(mode="after")
    def _unique_batches(self) -> Self:
        numbers = [batch.batch_number for batch in self.batches]
        if len(set(numbers)) != len(numbers):
            raise ValueError("batch_number values must be unique within an item")
        return self
