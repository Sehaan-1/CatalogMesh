"""Supermarket catalog contracts — version 2.

Delta vs v1: ``unit_price`` + ``is_weighted`` flag become mutually exclusive
``unit_price`` / ``price_per_kg`` fields — the flag no longer reinterprets a
sibling field, so downstream consumers cannot read the wrong price type.
"""

from typing import Self

from pydantic import Field, model_validator

from catalogmesh.contracts.base import CanonicalModel, Gtin, Money


class SupermarketItemV2(CanonicalModel):
    sku: str = Field(min_length=1)
    name: str = Field(min_length=1)
    gtin: Gtin
    unit_price: Money | None = None
    price_per_kg: Money | None = None
    stock_count: int = Field(ge=0)

    @model_validator(mode="after")
    def _exactly_one_price(self) -> Self:
        set_fields = [
            name for name in ("unit_price", "price_per_kg") if getattr(self, name) is not None
        ]
        if len(set_fields) != 1:
            raise ValueError(
                f"exactly one of unit_price / price_per_kg must be set, got {set_fields or 'none'}"
            )
        return self
