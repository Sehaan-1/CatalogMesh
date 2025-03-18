"""Supermarket catalog contracts — version 1.

Partner-facing shape: a single ``unit_price`` plus an ``is_weighted`` flag
interpreting it as per-kg. v2 splits this into mutually exclusive fields —
see catalogmesh/contracts/upcasters.py for the delta.
"""

from typing import Self

from pydantic import Field, model_validator

from catalogmesh.contracts.base import CanonicalModel, Gtin, Money


class SupermarketItemV1(CanonicalModel):
    sku: str = Field(min_length=1)
    name: str = Field(min_length=1)
    gtin: Gtin
    unit_price: Money
    is_weighted: bool = False
    stock_count: int = Field(ge=0)

    @model_validator(mode="after")
    def _weighted_price_sane(self) -> Self:
        # Weighted items priced per kilo must not carry a zero rate: the
        # blast-radius guard treats zero prices as a wipeout signal.
        if self.is_weighted and self.unit_price == 0:
            raise ValueError("weighted items must have a positive price_per_kg equivalent")
        return self
