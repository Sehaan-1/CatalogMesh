"""Unit tests for the DLQ error taxonomy classifier (pure, no database)."""

import pytest
from pydantic import ValidationError

from catalogmesh.contracts import PharmacyItemV1, RestaurantItemV1, SupermarketItemV1
from catalogmesh.db.repo import DlqErrorType
from catalogmesh.worker.classify import classify_validation_error, format_validation_error


def _validation_error(model_cls, payload) -> ValidationError:
    with pytest.raises(ValidationError) as excinfo:
        model_cls.model_validate(payload)
    return excinfo.value


def _restaurant(**overrides) -> dict:
    payload = {
        "item_id": "r1",
        "name": "Burger",
        "price": "8.99",
        "meal_periods": ["lunch"],
    }
    payload.update(overrides)
    return payload


def test_negative_price_is_invalid_price() -> None:
    exc = _validation_error(RestaurantItemV1, _restaurant(price="-1.00"))
    assert classify_validation_error(exc) is DlqErrorType.INVALID_PRICE


def test_excess_price_precision_is_invalid_price() -> None:
    exc = _validation_error(RestaurantItemV1, _restaurant(price="10.12345"))
    assert classify_validation_error(exc) is DlqErrorType.INVALID_PRICE


def test_bad_gtin_is_missing_gtin() -> None:
    exc = _validation_error(
        SupermarketItemV1,
        {
            "sku": "S1",
            "name": "Chocolate",
            "gtin": "4006381333932",  # wrong check digit
            "unit_price": "2.49",
            "stock_count": 3,
        },
    )
    assert classify_validation_error(exc) is DlqErrorType.MISSING_GTIN


def test_bad_dosage_is_schema_mismatch() -> None:
    exc = _validation_error(
        PharmacyItemV1,
        {
            "product_code": "P1",
            "name": "Drug",
            "dosage": "twice daily with food",  # must be '<amount><unit>'
            "gtin": "4006381333931",
            "rx_required": False,
            "active_ingredient": "Ibuprofen",
            "price": "5.99",
        },
    )
    assert classify_validation_error(exc) is DlqErrorType.SCHEMA_MISMATCH


def test_missing_required_field_is_schema_mismatch() -> None:
    # identifier gone, price intact: not a price problem, a schema problem
    exc = _validation_error(
        RestaurantItemV1,
        {"name": "No identifier", "price": "1.00", "meal_periods": ["lunch"]},
    )
    assert classify_validation_error(exc) is DlqErrorType.SCHEMA_MISMATCH


def test_gtin_wins_over_price_when_both_fail() -> None:
    # deterministic priority: identifier problems before value problems
    exc = _validation_error(
        SupermarketItemV1,
        {
            "sku": "S2",
            "name": "Chocolate",
            "gtin": "4006381333932",
            "unit_price": "-1.00",
            "stock_count": 3,
        },
    )
    assert classify_validation_error(exc) is DlqErrorType.MISSING_GTIN


def test_format_is_loc_annotated() -> None:
    exc = _validation_error(RestaurantItemV1, _restaurant(price="-1.00"))
    detail = format_validation_error(exc)
    assert "price" in detail


def test_format_truncates_many_errors() -> None:
    # price + unknown meal period + modifier window inversion + combo component
    # -> four errors, detail must cap at three
    payload = _restaurant(price="-1.00", meal_periods=["brunch"])
    payload["modifier_groups"] = [
        {
            "group_id": "side",
            "name": "Side",
            "min_selection": 2,
            "max_selection": 1,
            "modifiers": [
                {"modifier_id": "m", "name": "M", "price_delta": "0.00"},
            ],
        }
    ]
    payload["combos"] = [
        {
            "combo_id": "c1",
            "name": "Combo",
            "components": [
                {
                    "component_id": "c",
                    "name": "Missing qty",
                    "min_qty": 1,
                    "max_qty": 1,
                }
            ],
        }
    ]
    exc = _validation_error(RestaurantItemV1, payload)
    detail = format_validation_error(exc, limit=3)
    parts = detail.split("; ")
    assert parts[-1] == "... and 2 more error(s)"
    assert len(parts) == 4  # three errors + the suffix, never more
    assert parts[0].startswith("price:")
