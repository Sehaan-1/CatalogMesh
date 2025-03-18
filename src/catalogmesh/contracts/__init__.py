"""Versioned canonical catalog contracts (v1/v2) for all three verticals."""

from catalogmesh.contracts.base import (
    CanonicalModel,
    Gtin,
    Money,
    PriceDelta,
    Strength,
    gtin_check_digit,
    validate_gtin,
)
from catalogmesh.contracts.keys import item_key
from catalogmesh.contracts.pharmacy.v1 import PharmacyItemV1
from catalogmesh.contracts.pharmacy.v2 import PharmacyItemV2
from catalogmesh.contracts.restaurant.v1 import RestaurantItemV1
from catalogmesh.contracts.restaurant.v2 import RestaurantItemV2
from catalogmesh.contracts.supermarket.v1 import SupermarketItemV1
from catalogmesh.contracts.supermarket.v2 import SupermarketItemV2
from catalogmesh.contracts.upcasters import (
    LATEST_VERSION,
    SUPPORTED_VERTICALS,
    UpcastError,
    get_model,
    upcast_to_latest,
    validate,
)

__all__ = [
    "LATEST_VERSION",
    "SUPPORTED_VERTICALS",
    "CanonicalModel",
    "Gtin",
    "Money",
    "PharmacyItemV1",
    "PharmacyItemV2",
    "PriceDelta",
    "RestaurantItemV1",
    "RestaurantItemV2",
    "Strength",
    "SupermarketItemV1",
    "SupermarketItemV2",
    "UpcastError",
    "get_model",
    "gtin_check_digit",
    "item_key",
    "upcast_to_latest",
    "validate",
    "validate_gtin",
]
