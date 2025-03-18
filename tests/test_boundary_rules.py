"""Boundary-rule unit tests: money precision, GTIN check digits, dosage and
schedule parsing — the invariants documented in docs/my-planning/004."""

from datetime import date
from decimal import Decimal

import pytest
from pydantic import ValidationError

from catalogmesh.contracts import (
    PharmacyItemV1,
    RestaurantItemV1,
    SupermarketItemV1,
    gtin_check_digit,
    validate_gtin,
)
from catalogmesh.contracts.pharmacy.v1 import normalize_dosage
from catalogmesh.contracts.pharmacy.v2 import DosageUnit, PharmacyItemV2
from catalogmesh.contracts.upcasters import upcast_to_latest

# --- money -----------------------------------------------------------------


@pytest.mark.parametrize("raw", ["-0.01", "-100"])
def test_negative_money_rejected(raw: str) -> None:
    with pytest.raises(ValidationError, match="greater_than_equal"):
        RestaurantItemV1.model_validate(
            {"item_id": "x", "name": "n", "price": raw, "meal_periods": ["lunch"]}
        )


@pytest.mark.parametrize("raw", ["10.12345", "0.00001"])
def test_money_over_four_decimal_places_rejected(raw: str) -> None:
    with pytest.raises(ValidationError, match="decimal places"):
        RestaurantItemV1.model_validate(
            {"item_id": "x", "name": "n", "price": raw, "meal_periods": ["lunch"]}
        )


@pytest.mark.parametrize("raw", ["0", "0.00", "1234567.8912", "10.1234"])
def test_valid_money_accepted(raw: str) -> None:
    item = RestaurantItemV1.model_validate(
        {"item_id": "x", "name": "n", "price": raw, "meal_periods": ["lunch"]}
    )
    assert item.price == Decimal(raw)


def test_non_finite_money_rejected() -> None:
    with pytest.raises(ValidationError):
        RestaurantItemV1.model_validate(
            {
                "item_id": "x",
                "name": "n",
                "price": Decimal("Infinity"),
                "meal_periods": ["lunch"],
            }
        )


# --- GTIN ------------------------------------------------------------------


def test_known_valid_ean13_passes() -> None:
    assert validate_gtin("4006381333931") == "4006381333931"
    assert validate_gtin("5901234123457") == "5901234123457"


def test_known_valid_upc_a_passes() -> None:
    assert validate_gtin("036000291452") == "036000291452"


def test_known_valid_gtin14_passes() -> None:
    assert validate_gtin("10856123456784") == "10856123456784"


def test_wrong_check_digit_rejected() -> None:
    # direct call raises ValueError; through a model it surfaces as ValidationError
    with pytest.raises(ValueError, match="check digit"):
        validate_gtin("4006381333932")
    with pytest.raises(ValidationError, match="check digit"):
        SupermarketItemV1.model_validate(
            {
                "sku": "s",
                "name": "n",
                "gtin": "4006381333932",
                "unit_price": "1.00",
                "stock_count": 1,
            }
        )


@pytest.mark.parametrize("bad", ["12345", "40063813339310", "400638133393A", "400638133393x"])
def test_malformed_gtin_rejected(bad: str) -> None:
    with pytest.raises(ValidationError):
        SupermarketItemV1.model_validate(
            {"sku": "s", "name": "n", "gtin": bad, "unit_price": "1.00", "stock_count": 1}
        )


def test_gtin_check_digit_helper_matches_known_codes() -> None:
    assert gtin_check_digit("400638133393") == "1"
    assert gtin_check_digit("03600029145") == "2"


def test_gtin_keeps_leading_zeros() -> None:
    item = SupermarketItemV1.model_validate(
        {"sku": "s", "name": "n", "gtin": "036000291452", "unit_price": "1.00", "stock_count": 1}
    )
    assert item.gtin == "036000291452"  # not int-truncated


# --- dosage & schedule -----------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "normalized"),
    [
        ("500mg", "500mg"),
        ("500 mg", "500mg"),
        ("500MG", "500mg"),
        ("0.5 ml", "0.5ml"),
        ("10 mcg", "10mcg"),
    ],
)
def test_dosage_normalization(raw: str, normalized: str) -> None:
    assert normalize_dosage(raw) == normalized


@pytest.mark.parametrize("raw", ["", "lots", "500mg extra", "0mg", "-5mg", "mg500", "500"])
def test_invalid_dosage_rejected(raw: str) -> None:
    with pytest.raises(ValidationError):
        PharmacyItemV1.model_validate(
            {
                "product_code": "p",
                "name": "n",
                "rx_required": False,
                "active_ingredient": "a",
                "dosage": raw,
                "price": "1.00",
            }
        )


def test_schedule_normalized_and_validated() -> None:
    item = PharmacyItemV1.model_validate(
        {
            "product_code": "p",
            "name": "n",
            "rx_required": True,
            "active_ingredient": "a",
            "dosage": "10mg",
            "price": "1.00",
            "compliance": {"controlled_schedule": " c-iii "},
        }
    )
    assert item.compliance is not None
    assert item.compliance.controlled_schedule == "C-III"


@pytest.mark.parametrize("raw", ["C-VI", "C-0", "schedule-2", "IV"])
def test_invalid_schedule_rejected(raw: str) -> None:
    with pytest.raises(ValidationError):
        PharmacyItemV1.model_validate(
            {
                "product_code": "p",
                "name": "n",
                "rx_required": True,
                "active_ingredient": "a",
                "dosage": "10mg",
                "price": "1.00",
                "compliance": {"controlled_schedule": raw},
            }
        )


# --- batches ----------------------------------------------------------------


def test_batch_expiry_floor_and_order() -> None:
    base = {
        "product_code": "p",
        "name": "n",
        "rx_required": False,
        "active_ingredient": "a",
        "dosage": "10mg",
        "price": "1.00",
    }
    # epoch-shaped expiry rejected
    with pytest.raises(ValidationError, match="2000-01-01"):
        PharmacyItemV1.model_validate(
            {
                **base,
                "batches": [{"batch_number": "b", "expiry_date": "1970-01-01", "quantity": 1}],
            }
        )
    # expiry before manufacture rejected
    with pytest.raises(ValidationError, match="after manufactured_on"):
        PharmacyItemV1.model_validate(
            {
                **base,
                "batches": [
                    {
                        "batch_number": "b",
                        "expiry_date": "2025-01-01",
                        "manufactured_on": "2026-01-01",
                        "quantity": 1,
                    }
                ],
            }
        )
    # negative quantity rejected
    with pytest.raises(ValidationError):
        PharmacyItemV1.model_validate(
            {
                **base,
                "batches": [{"batch_number": "b", "expiry_date": "2027-01-01", "quantity": -1}],
            }
        )
    # valid order accepted
    ok = PharmacyItemV1.model_validate(
        {
            **base,
            "batches": [
                {
                    "batch_number": "b",
                    "expiry_date": "2027-01-01",
                    "manufactured_on": "2026-01-01",
                    "quantity": 5,
                }
            ],
        }
    )
    assert ok.batches[0].expiry_date == date(2027, 1, 1)


# --- restaurant select window ----------------------------------------------


def test_modifier_select_window_invariants() -> None:
    base_options = [
        {"option_id": "a", "name": "A", "price_delta": "0"},
        {"option_id": "b", "name": "B", "price_delta": "0"},
    ]
    item = {
        "item_id": "x",
        "name": "n",
        "price": "1.00",
        "meal_periods": ["lunch"],
        "modifier_groups": [
            {
                "group_id": "g",
                "name": "G",
                "min_select": 0,
                "max_select": 2,
                "options": base_options,
            }
        ],
    }
    assert RestaurantItemV1.model_validate(item)

    # max < min rejected
    with pytest.raises(ValidationError, match="max_select"):
        RestaurantItemV1.model_validate(
            {
                **item,
                "modifier_groups": [
                    {
                        "group_id": "g",
                        "name": "G",
                        "min_select": 2,
                        "max_select": 1,
                        "options": base_options,
                    }
                ],
            }
        )

    # max > number of options rejected
    with pytest.raises(ValidationError, match="exceed the number of options"):
        RestaurantItemV1.model_validate(
            {
                **item,
                "modifier_groups": [
                    {
                        "group_id": "g",
                        "name": "G",
                        "min_select": 0,
                        "max_select": 3,
                        "options": base_options,
                    }
                ],
            }
        )


# --- v2-only invariants -----------------------------------------------------


def test_supermarket_v2_exclusive_pricing() -> None:
    from catalogmesh.contracts import SupermarketItemV2

    base = {"sku": "s", "name": "n", "gtin": "4006381333931", "stock_count": 1}
    assert SupermarketItemV2.model_validate({**base, "unit_price": "1.00"})
    assert SupermarketItemV2.model_validate({**base, "price_per_kg": "2.00"})
    with pytest.raises(ValidationError, match="exactly one"):
        SupermarketItemV2.model_validate(base)
    with pytest.raises(ValidationError, match="exactly one"):
        SupermarketItemV2.model_validate({**base, "unit_price": "1.00", "price_per_kg": "2.00"})


def test_restaurant_v2_requires_windows() -> None:
    from catalogmesh.contracts import RestaurantItemV2

    with pytest.raises(ValidationError):
        RestaurantItemV2.model_validate(
            {"item_id": "x", "name": "n", "price": "1.00", "meal_periods": ["lunch"]}
        )


def test_pharmacy_v2_dosage_structured() -> None:
    result = upcast_to_latest(
        "pharmacy",
        {
            "product_code": "p",
            "name": "n",
            "rx_required": False,
            "active_ingredient": "a",
            "dosage": "2.5g",
            "price": "1.00",
        },
    )
    assert isinstance(result, PharmacyItemV2)
    assert result.dosage.unit is DosageUnit.G
    assert result.dosage.strength == Decimal("2.5")
