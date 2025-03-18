"""v1 -> v2 upcaster tests: semantic preservation, extras carry-through, and
typed failure modes (ValidationError vs UpcastError)."""

from decimal import Decimal

import pytest
from pydantic import ValidationError

from catalogmesh.contracts import (
    LATEST_VERSION,
    PharmacyItemV1,
    RestaurantItemV1,
    UpcastError,
    get_model,
    upcast_to_latest,
    validate,
)
from catalogmesh.contracts.pharmacy.v2 import ControlledSchedule, DosageUnit, PharmacyItemV2
from catalogmesh.contracts.restaurant.v2 import DayOfWeek, MealPeriod, RestaurantItemV2
from catalogmesh.contracts.supermarket.v2 import SupermarketItemV2
from tests.conftest import FIXTURES_ROOT, load_fixture


def _upcast_fixture(name: str) -> object:
    path = FIXTURES_ROOT / name
    vertical = path.parent.name
    return upcast_to_latest(vertical, load_fixture(path), from_version=1)


# --- semantic preservation -------------------------------------------------


def test_restaurant_upcast_maps_periods_and_derives_windows() -> None:
    result = _upcast_fixture("restaurant/v1_valid_full.json")
    assert isinstance(result, RestaurantItemV2)
    assert set(result.meal_periods) == {MealPeriod.LUNCH, MealPeriod.DINNER}
    # one derived window per meal period, all days covered
    assert len(result.availability_windows) == 2
    assert all(set(window.days) == set(DayOfWeek) for window in result.availability_windows)
    assert (
        result.price
        == RestaurantItemV1.model_validate(
            load_fixture(FIXTURES_ROOT / "restaurant/v1_valid_full.json")
        ).price
    )
    # modifier groups and combos survive the version bump
    assert len(result.modifier_groups) == 2
    assert result.modifier_groups[1].options[2].price_delta == pytest.approx(-0.5)
    assert result.combos[0].component_item_ids == [
        "r-burger-001",
        "r-fries-001",
        "r-shake-001",
    ]


def test_restaurant_upcast_carries_unknown_partner_fields() -> None:
    result = _upcast_fixture("restaurant/v1_valid_full.json")
    assert isinstance(result, RestaurantItemV2)
    # profiler inputs must survive the version bump
    assert result.model_extra == {"prep_lead_time_mins": 12, "partner_banner": "summer-menu"}


def test_supermarket_upcast_weighted_moves_price_to_per_kg() -> None:
    result = _upcast_fixture("supermarket/v1_valid_weighted.json")
    assert isinstance(result, SupermarketItemV2)
    assert result.unit_price is None
    assert result.price_per_kg is not None
    assert result.price_per_kg == Decimal("1.29")
    assert result.stock_count == 320
    assert not result.model_extra  # weighted fixture carries no unknown fields


def test_supermarket_upcast_unit_price_stays_put() -> None:
    result = _upcast_fixture("supermarket/v1_valid_unit_price.json")
    assert isinstance(result, SupermarketItemV2)
    assert result.unit_price is not None
    assert result.price_per_kg is None
    assert result.model_extra == {"aisle": "7"}


def test_pharmacy_upcast_structures_dosage_and_schedule() -> None:
    result = _upcast_fixture("pharmacy/v1_valid_full.json")
    assert isinstance(result, PharmacyItemV2)
    assert result.dosage.strength == pytest.approx(500)
    assert result.dosage.unit is DosageUnit.MG
    assert result.compliance is not None
    assert result.compliance.controlled_schedule is ControlledSchedule.C_II
    assert len(result.batches) == 2
    # cold_chain_required is the canonical schema-gap example
    assert result.model_extra == {"cold_chain_required": False}


def test_pharmacy_upcast_minimal_keeps_optional_absent() -> None:
    result = _upcast_fixture("pharmacy/v1_valid_minimal.json")
    assert isinstance(result, PharmacyItemV2)
    assert result.compliance is None
    assert result.batches == []


# --- registry & failure modes ----------------------------------------------


def test_upcast_returns_latest_version() -> None:
    result = upcast_to_latest(
        "restaurant",
        {"item_id": "x", "name": "n", "price": "1.00", "meal_periods": ["lunch"]},
    )
    assert LATEST_VERSION == 2
    assert isinstance(result, RestaurantItemV2)


def test_unknown_vertical_raises_upcast_error() -> None:
    with pytest.raises(UpcastError, match="unknown vertical"):
        upcast_to_latest("fuel", {})


def test_unsupported_version_raises_upcast_error() -> None:
    with pytest.raises(UpcastError, match="no contract"):
        get_model("restaurant", 3)


def test_invalid_v1_payload_raises_validation_error_not_upcast_error() -> None:
    # Taxonomy matters: a bad payload is SCHEMA_MISMATCH (ValidationError),
    # an unsupported conversion is an UpcastError — the worker maps them apart.
    with pytest.raises(ValidationError):
        upcast_to_latest(
            "supermarket",
            {
                "sku": "s",
                "name": "n",
                "gtin": "4006381333932",  # wrong check digit
                "unit_price": "1.00",
                "stock_count": 1,
            },
        )


def test_validate_returns_requested_version() -> None:
    v1 = validate(
        "restaurant",
        1,
        {"item_id": "x", "name": "n", "price": "1.00", "meal_periods": ["lunch"]},
    )
    assert isinstance(v1, RestaurantItemV1)
    v2 = validate(
        "restaurant",
        2,
        {
            "item_id": "x",
            "name": "n",
            "price": "1.00",
            "meal_periods": ["lunch"],
            "availability_windows": [
                {"days": ["monday"], "start_time": "11:00:00", "end_time": "15:00:00"}
            ],
        },
    )
    assert isinstance(v2, RestaurantItemV2)


def test_every_valid_v1_fixture_upcasts_to_valid_v2() -> None:
    """End-to-end invariant: valid v1 always produces valid v2."""
    for path in sorted(FIXTURES_ROOT.rglob("v1_valid_*.json")):
        result = upcast_to_latest(path.parent.name, load_fixture(path))
        assert isinstance(
            result,
            (RestaurantItemV2, SupermarketItemV2, PharmacyItemV2),
        ), f"{path} produced {type(result).__name__}"
        # and the result re-validates cleanly under its own model
        get_model(path.parent.name, 2).model_validate(result.model_dump())


def test_pharmacy_v1_pattern_guarantees_total_upcast() -> None:
    """v1 pattern validation is what makes the dosage upcast total — prove the
    edge values the parser must handle all pass both sides."""
    for dosage, strength in [("500mg", 500), ("0.5 ml", 0.5), ("10mcg", 10), ("1 IU", 1)]:
        item = PharmacyItemV1.model_validate(
            {
                "product_code": "p",
                "name": "n",
                "rx_required": False,
                "active_ingredient": "a",
                "dosage": dosage,
                "price": "1.00",
            }
        )
        result = upcast_to_latest("pharmacy", item.model_dump())
        assert isinstance(result, PharmacyItemV2)
        assert result.dosage.strength == pytest.approx(strength)
