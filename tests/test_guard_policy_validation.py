"""Range validation for per-merchant blast-radius thresholds (guard layer)."""

import math

import pytest

from catalogmesh.guard import (
    BlastRadiusPolicy,
    set_policy,
    validate_policy_thresholds,
)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_deactivated_pct": 0.0},
        {"max_deactivated_pct": 100.0},
        {"max_zero_price_pct": 0.0},
        {"max_zero_price_pct": 100.0},
        {"max_price_ratio": 1.0},
        {"max_price_ratio": 10.0},
    ],
)
def test_validate_policy_thresholds_accepts_in_range(kwargs) -> None:
    validate_policy_thresholds(**kwargs)  # must not raise


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_deactivated_pct": -0.1},
        {"max_deactivated_pct": 100.1},
        {"max_zero_price_pct": -1.0},
        {"max_zero_price_pct": 101.0},
        {"max_price_ratio": 0.99},
        {"max_price_ratio": 0.0},
        {"max_price_ratio": -2.0},
        {"max_deactivated_pct": math.nan},
        {"max_zero_price_pct": math.inf},
        {"max_price_ratio": math.inf},
        {"max_price_ratio": math.nan},
    ],
)
def test_validate_policy_thresholds_rejects_out_of_range(kwargs) -> None:
    with pytest.raises(ValueError):
        validate_policy_thresholds(**kwargs)


def test_blast_radius_policy_rejects_out_of_range() -> None:
    with pytest.raises(ValueError, match="max_deactivated_pct"):
        BlastRadiusPolicy(max_deactivated_pct=150.0)
    with pytest.raises(ValueError, match="max_price_ratio"):
        BlastRadiusPolicy(max_price_ratio=0.5)


class _NoTouchConn:
    """Fails the test if validation lets a write path reach the database."""

    async def fetchrow(self, *args, **kwargs):  # pragma: no cover
        raise AssertionError("database must not be touched for invalid thresholds")

    async def execute(self, *args, **kwargs):  # pragma: no cover
        raise AssertionError("database must not be touched for invalid thresholds")


async def test_set_policy_validates_before_touching_db() -> None:
    with pytest.raises(ValueError, match="max_zero_price_pct"):
        await set_policy(_NoTouchConn(), "m-x", max_zero_price_pct=200.0)  # type: ignore[arg-type]
