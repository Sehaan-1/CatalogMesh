"""Extract the canonical item key from a contract model.

The three verticals name their identifiers differently (item_id / sku /
product_code); the worker needs one seam for "which row of canonical_items is
this?" without branching on verticals itself.
"""

from catalogmesh.contracts.base import CanonicalModel
from catalogmesh.contracts.pharmacy.v1 import PharmacyItemV1
from catalogmesh.contracts.pharmacy.v2 import PharmacyItemV2
from catalogmesh.contracts.restaurant.v1 import RestaurantItemV1
from catalogmesh.contracts.restaurant.v2 import RestaurantItemV2
from catalogmesh.contracts.supermarket.v1 import SupermarketItemV1
from catalogmesh.contracts.supermarket.v2 import SupermarketItemV2


def item_key(model: CanonicalModel) -> str:
    """Return the partner identifier that keys canonical_items for this model."""
    if isinstance(model, (RestaurantItemV1, RestaurantItemV2)):
        return model.item_id
    if isinstance(model, (SupermarketItemV1, SupermarketItemV2)):
        return model.sku
    if isinstance(model, (PharmacyItemV1, PharmacyItemV2)):
        return model.product_code
    raise ValueError(f"no item-key mapping for contract model {type(model).__name__!r}")
