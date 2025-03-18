"""Restaurant catalog contracts — version 2.

Delta vs v1: meal periods become an enum and each item carries explicit
``availability_windows`` (day-of-week + time range). Sub-models (modifier
groups, combos) are v2-local copies on purpose: a v1 edit must never silently
change v2 behavior (version isolation — see docs/my-planning/002).
"""

from datetime import time
from decimal import Decimal
from enum import StrEnum
from typing import Self

from pydantic import Field, model_validator

from catalogmesh.contracts.base import CanonicalModel, Money, PriceDelta


class MealPeriod(StrEnum):
    BREAKFAST = "breakfast"
    BRUNCH = "brunch"
    LUNCH = "lunch"
    DINNER = "dinner"
    LATE_NIGHT = "late_night"


class DayOfWeek(StrEnum):
    MONDAY = "monday"
    TUESDAY = "tuesday"
    WEDNESDAY = "wednesday"
    THURSDAY = "thursday"
    FRIDAY = "friday"
    SATURDAY = "saturday"
    SUNDAY = "sunday"


class AvailabilityWindowV2(CanonicalModel):
    """A weekly availability window; ``end < start`` means it crosses midnight."""

    days: list[DayOfWeek] = Field(min_length=1)
    start_time: time
    end_time: time

    @model_validator(mode="after")
    def _check_window(self) -> Self:
        if len(set(self.days)) != len(self.days):
            raise ValueError("days must be unique within an availability window")
        if self.start_time == self.end_time:
            raise ValueError(
                "start_time and end_time must differ "
                "(end < start means the window crosses midnight)"
            )
        return self


class ModifierOptionV2(CanonicalModel):
    option_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    price_delta: PriceDelta = Decimal("0")


class ModifierGroupV2(CanonicalModel):
    group_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    min_select: int = Field(ge=0)
    max_select: int = Field(ge=1)
    options: list[ModifierOptionV2] = Field(min_length=1)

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


class ComboV2(CanonicalModel):
    combo_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    component_item_ids: list[str] = Field(min_length=2)

    @model_validator(mode="after")
    def _unique_components(self) -> Self:
        if len(set(self.component_item_ids)) != len(self.component_item_ids):
            raise ValueError("component_item_ids must be unique within a combo")
        return self


class RestaurantItemV2(CanonicalModel):
    item_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    description: str | None = None
    price: Money
    meal_periods: list[MealPeriod] = Field(min_length=1)
    availability_windows: list[AvailabilityWindowV2] = Field(min_length=1)
    modifier_groups: list[ModifierGroupV2] = Field(default_factory=list)
    combos: list[ComboV2] = Field(default_factory=list)

    @model_validator(mode="after")
    def _unique_meal_periods(self) -> Self:
        if len(set(self.meal_periods)) != len(self.meal_periods):
            raise ValueError("meal_periods must be unique")
        return self
