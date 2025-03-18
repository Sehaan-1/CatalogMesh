"""Restaurant catalog contracts — version 1.

Partner-facing shape: meal periods are free-form strings (normalized to a known
set) because POS feeds label them inconsistently; availability windows do not
exist yet. See catalogmesh/contracts/upcasters.py for the v1 -> v2 delta.
"""

from decimal import Decimal
from typing import Self

from pydantic import Field, field_validator, model_validator

from catalogmesh.contracts.base import CanonicalModel, Money, PriceDelta

KNOWN_MEAL_PERIODS: frozenset[str] = frozenset(
    {"breakfast", "brunch", "lunch", "dinner", "late_night"}
)


class ModifierOptionV1(CanonicalModel):
    option_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    price_delta: PriceDelta = Decimal("0")


class ModifierGroupV1(CanonicalModel):
    group_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    min_select: int = Field(ge=0)
    max_select: int = Field(ge=1)
    options: list[ModifierOptionV1] = Field(min_length=1)

    @model_validator(mode="after")
    def _check_select_window(self) -> Self:
        if self.max_select < self.min_select:
            raise ValueError(
                f"max_select ({self.max_select}) must be >= min_select ({self.min_select})"
            )
        if self.max_select > len(self.options):
            raise ValueError("max_select cannot exceed the number of options")
        option_ids = [option.option_id for option in self.options]
        if len(set(option_ids)) != len(option_ids):
            raise ValueError("option_id values must be unique within a modifier group")
        return self


class ComboV1(CanonicalModel):
    combo_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    component_item_ids: list[str] = Field(min_length=2)

    @model_validator(mode="after")
    def _unique_components(self) -> Self:
        if len(set(self.component_item_ids)) != len(self.component_item_ids):
            raise ValueError("component_item_ids must be unique within a combo")
        return self


class RestaurantItemV1(CanonicalModel):
    item_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    description: str | None = None
    price: Money
    meal_periods: list[str] = Field(min_length=1)
    modifier_groups: list[ModifierGroupV1] = Field(default_factory=list)
    combos: list[ComboV1] = Field(default_factory=list)

    @field_validator("meal_periods")
    @classmethod
    def _normalize_meal_periods(cls, value: list[str]) -> list[str]:
        normalized = [period.strip().lower() for period in value]
        if any(not period for period in normalized):
            raise ValueError("meal_periods entries must be non-empty")
        unknown = sorted({period for period in normalized if period not in KNOWN_MEAL_PERIODS})
        if unknown:
            raise ValueError(
                f"unknown meal periods {unknown}; expected subset of {sorted(KNOWN_MEAL_PERIODS)}"
            )
        if len(set(normalized)) != len(normalized):
            raise ValueError("meal_periods must be unique (case-insensitive)")
        return normalized
