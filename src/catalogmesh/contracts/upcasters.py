"""Explicit v1 -> v2 upcasters and the contract-version registry.

Upcasters are pure functions: validated v1 model in, v2 model out. Conversion
failures raise :class:`UpcastError` — distinct from pydantic's
``ValidationError`` — so the worker can classify them into the DLQ taxonomy
(``SCHEMA_MISMATCH``) instead of treating them as ordinary validation noise.

Unknown partner fields (``extra="allow"``) ride through every upcast via
``model_dump()`` so the schema-gap profiler sees them regardless of the
payload's original version.
"""

from collections.abc import Callable, Mapping
from datetime import time
from decimal import Decimal
from typing import Any

from catalogmesh.contracts.base import CanonicalModel
from catalogmesh.contracts.pharmacy.v1 import DOSAGE_PATTERN, PharmacyItemV1
from catalogmesh.contracts.pharmacy.v2 import (
    ComplianceV2,
    ControlledSchedule,
    DosageUnit,
    DosageV2,
    PharmacyItemV2,
)
from catalogmesh.contracts.restaurant.v1 import RestaurantItemV1
from catalogmesh.contracts.restaurant.v2 import (
    AvailabilityWindowV2,
    DayOfWeek,
    MealPeriod,
    RestaurantItemV2,
)
from catalogmesh.contracts.supermarket.v1 import SupermarketItemV1
from catalogmesh.contracts.supermarket.v2 import SupermarketItemV2

LATEST_VERSION = 2
SUPPORTED_VERTICALS = ("restaurant", "supermarket", "pharmacy")


class UpcastError(ValueError):
    """A payload could not be converted to the target contract version."""


# Canonical default service windows per meal period (all days). These are
# conservative guesses derived from industry norms — documented in the upcaster
# rather than hidden in validation, per docs/my-planning/002.
_MEAL_PERIOD_WINDOWS: dict[MealPeriod, tuple[time, time]] = {
    MealPeriod.BREAKFAST: (time(6, 0), time(11, 0)),
    MealPeriod.BRUNCH: (time(10, 0), time(15, 0)),
    MealPeriod.LUNCH: (time(11, 0), time(15, 0)),
    MealPeriod.DINNER: (time(17, 0), time(22, 0)),
    MealPeriod.LATE_NIGHT: (time(22, 0), time(2, 0)),  # crosses midnight
}
_ALL_DAYS = list(DayOfWeek)


def restaurant_v1_to_v2(item: RestaurantItemV1) -> RestaurantItemV2:
    """Map meal-period strings to the enum and derive availability windows."""
    payload = item.model_dump()
    periods = [MealPeriod(period) for period in item.meal_periods]
    payload["meal_periods"] = periods
    payload["availability_windows"] = [
        AvailabilityWindowV2(
            days=_ALL_DAYS,
            start_time=_MEAL_PERIOD_WINDOWS[period][0],
            end_time=_MEAL_PERIOD_WINDOWS[period][1],
        )
        for period in periods
    ]
    return RestaurantItemV2.model_validate(payload)


def supermarket_v1_to_v2(item: SupermarketItemV1) -> SupermarketItemV2:
    """Replace the ``is_weighted`` flag with mutually exclusive price fields."""
    payload = item.model_dump()
    payload.pop("is_weighted", None)
    if item.is_weighted:
        payload["unit_price"] = None
        payload["price_per_kg"] = item.unit_price
    else:
        payload["unit_price"] = item.unit_price
        payload["price_per_kg"] = None
    return SupermarketItemV2.model_validate(payload)


def pharmacy_v1_to_v2(item: PharmacyItemV1) -> PharmacyItemV2:
    """Structure the dosage string and widen the schedule string to an enum."""
    payload = item.model_dump()
    match = DOSAGE_PATTERN.fullmatch(item.dosage)
    if match is None:  # unreachable: v1 already pattern-validates dosage
        raise UpcastError(f"cannot parse dosage {item.dosage!r} for {item.product_code!r}")
    payload["dosage"] = DosageV2(
        strength=Decimal(match.group("amount")),
        unit=DosageUnit(match.group("unit")),
    )
    compliance = item.compliance
    if compliance is None:
        payload["compliance"] = None
    else:
        payload["compliance"] = ComplianceV2(
            controlled_schedule=(
                None
                if compliance.controlled_schedule is None
                else ControlledSchedule(compliance.controlled_schedule)
            )
        )
    return PharmacyItemV2.model_validate(payload)


_UPCASTERS: dict[tuple[str, int, int], Callable[[Any], Any]] = {
    ("restaurant", 1, 2): restaurant_v1_to_v2,
    ("supermarket", 1, 2): supermarket_v1_to_v2,
    ("pharmacy", 1, 2): pharmacy_v1_to_v2,
}


def get_model(vertical: str, version: int) -> type[CanonicalModel]:
    """Look up the contract model for ``(vertical, version)``."""
    matches: dict[tuple[str, int], type[CanonicalModel]] = {
        ("restaurant", 1): RestaurantItemV1,
        ("restaurant", 2): RestaurantItemV2,
        ("supermarket", 1): SupermarketItemV1,
        ("supermarket", 2): SupermarketItemV2,
        ("pharmacy", 1): PharmacyItemV1,
        ("pharmacy", 2): PharmacyItemV2,
    }
    try:
        return matches[(vertical, version)]
    except KeyError:
        raise UpcastError(
            f"no contract for vertical={vertical!r} version={version}; supported: {sorted(matches)}"
        ) from None


def validate(vertical: str, version: int, payload: Mapping[str, Any]) -> CanonicalModel:
    """Validate ``payload`` against the given contract version."""
    return get_model(vertical, version).model_validate(dict(payload))


def upcast_to_latest(
    vertical: str,
    payload: Mapping[str, Any],
    from_version: int = 1,
) -> CanonicalModel:
    """Validate ``payload`` at ``from_version``, then chain upcasts to latest.

    Raises ``ValidationError`` (payload invalid for its stated version) or
    :class:`UpcastError` (version unsupported / conversion impossible).
    """
    if vertical not in SUPPORTED_VERTICALS:
        raise UpcastError(f"unknown vertical {vertical!r}; expected one of {SUPPORTED_VERTICALS}")
    current_version = from_version
    current: CanonicalModel = validate(vertical, current_version, payload)
    while current_version < LATEST_VERSION:
        key = (vertical, current_version, current_version + 1)
        upcaster = _UPCASTERS.get(key)
        if upcaster is None:
            raise UpcastError(f"no upcaster registered for {key}; available: {sorted(_UPCASTERS)}")
        current = upcaster(current)
        current_version += 1
    return current
