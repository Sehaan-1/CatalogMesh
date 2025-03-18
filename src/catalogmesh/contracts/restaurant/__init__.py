"""Restaurant contract versions."""

from catalogmesh.contracts.restaurant.v1 import (
    KNOWN_MEAL_PERIODS,
    ComboV1,
    ModifierGroupV1,
    ModifierOptionV1,
    RestaurantItemV1,
)
from catalogmesh.contracts.restaurant.v2 import (
    AvailabilityWindowV2,
    ComboV2,
    DayOfWeek,
    MealPeriod,
    ModifierGroupV2,
    ModifierOptionV2,
    RestaurantItemV2,
)

__all__ = [
    "KNOWN_MEAL_PERIODS",
    "AvailabilityWindowV2",
    "ComboV1",
    "ComboV2",
    "DayOfWeek",
    "MealPeriod",
    "ModifierGroupV1",
    "ModifierGroupV2",
    "ModifierOptionV1",
    "ModifierOptionV2",
    "RestaurantItemV1",
    "RestaurantItemV2",
]
