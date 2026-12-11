"""On-call CLI: ``policy show`` (effective blast-radius thresholds per merchant)."""

import asyncio
import json

import pytest

from catalogmesh.cli import build_parser, main
from catalogmesh.guard import get_policy, set_policy
from tests.conftest import seed_merchant

MERCHANT = "m-policy"


async def _main(argv: list[str]) -> int:
    """Run main() on a worker thread (it calls asyncio.run internally)."""
    return await asyncio.to_thread(main, argv)


def test_policy_show_parser_defaults() -> None:
    args = build_parser().parse_args(["policy", "show", "--merchant", MERCHANT])
    assert args.command == "policy"
    assert args.policy_command == "show"
    assert args.merchant == MERCHANT
    assert args.format == "table"


def test_policy_show_parser_accepts_merchant_id_alias_and_plural() -> None:
    args = build_parser().parse_args(["policies", "show", "--merchant-id", MERCHANT])
    assert args.command in {"policy", "policies"}
    assert args.merchant == MERCHANT


async def test_policy_show_defaults_when_unconfigured(pool, test_db_uri, capsys) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")

    code = await _main(["policy", "show", "--merchant", MERCHANT, "--dsn", test_db_uri])
    out = capsys.readouterr().out

    assert code == 0
    assert MERCHANT in out
    assert "max_deactivated_pct" in out
    assert "25.0000" in out
    assert "5.0000" in out
    assert "3.0000" in out


async def test_policy_show_json_carries_effective_thresholds(pool, test_db_uri, capsys) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    async with pool.acquire() as conn:
        await set_policy(conn, MERCHANT, max_deactivated_pct=10.0, max_price_ratio=2.5)

    code = await _main(
        ["policy", "show", "--merchant", MERCHANT, "--format", "json", "--dsn", test_db_uri]
    )
    payload = json.loads(capsys.readouterr().out)

    assert code == 0
    assert payload["merchant_id"] == MERCHANT
    assert payload["max_deactivated_pct"] == 10.0
    assert payload["max_zero_price_pct"] == 5.0
    assert payload["max_price_ratio"] == 2.5
    assert payload["policy"] == {
        "max_deactivated_pct": 10.0,
        "max_zero_price_pct": 5.0,
        "max_price_ratio": 2.5,
    }


# ---------------------------------------------------------------------------
# policy set
# ---------------------------------------------------------------------------


def test_policy_set_parser_defaults_to_no_change() -> None:
    args = build_parser().parse_args(["policy", "set", "--merchant", MERCHANT])
    assert args.policy_command == "set"
    assert args.max_deactivated_pct is None
    assert args.max_zero_price_pct is None
    assert args.max_price_ratio is None
    assert args.format == "table"


def test_policy_set_parser_accepts_range_boundaries() -> None:
    args = build_parser().parse_args(
        [
            "policy",
            "set",
            "--merchant",
            MERCHANT,
            "--max-deactivated-pct",
            "0",
            "--max-zero-price-pct",
            "100",
            "--max-price-ratio",
            "1",
        ]
    )
    assert args.max_deactivated_pct == 0.0
    assert args.max_zero_price_pct == 100.0
    assert args.max_price_ratio == 1.0


@pytest.mark.parametrize(
    "argv",
    [
        ["policy", "set", "--merchant", MERCHANT, "--max-deactivated-pct", "-0.1"],
        ["policy", "set", "--merchant", MERCHANT, "--max-deactivated-pct", "100.1"],
        ["policy", "set", "--merchant", MERCHANT, "--max-zero-price-pct", "-1"],
        ["policy", "set", "--merchant", MERCHANT, "--max-zero-price-pct", "101"],
        ["policy", "set", "--merchant", MERCHANT, "--max-price-ratio", "0.99"],
        ["policy", "set", "--merchant", MERCHANT, "--max-price-ratio", "0"],
        ["policy", "set", "--merchant", MERCHANT, "--max-price-ratio", "inf"],
        ["policy", "set", "--merchant", MERCHANT, "--max-deactivated-pct", "nan"],
    ],
)
def test_policy_set_parser_rejects_out_of_range(argv) -> None:
    with pytest.raises(SystemExit) as excinfo:
        build_parser().parse_args(argv)
    assert excinfo.value.code == 2


async def test_policy_set_updates_only_given_thresholds(pool, test_db_uri, capsys) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    await seed_merchant(pool, merchant_id="m-other-policy", vertical="supermarket")

    code = await _main(
        [
            "policy",
            "set",
            "--merchant",
            MERCHANT,
            "--max-deactivated-pct",
            "10",
            "--max-price-ratio",
            "2.5",
            "--format",
            "json",
            "--dsn",
            test_db_uri,
        ]
    )
    payload = json.loads(capsys.readouterr().out)

    assert code == 0
    assert payload["merchant_id"] == MERCHANT
    assert payload["max_deactivated_pct"] == 10.0
    assert payload["max_zero_price_pct"] == 5.0  # untouched: default preserved
    assert payload["max_price_ratio"] == 2.5

    async with pool.acquire() as conn:
        effective = await get_policy(conn, MERCHANT)
        other = await get_policy(conn, "m-other-policy")
    assert (effective.max_deactivated_pct, effective.max_price_ratio) == (10.0, 2.5)
    assert other.max_deactivated_pct == 25.0  # per-merchant: other merchant unaffected


async def test_policy_set_table_output_and_show_roundtrip(pool, test_db_uri, capsys) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")

    code = await _main(
        [
            "policy",
            "set",
            "--merchant",
            MERCHANT,
            "--max-zero-price-pct",
            "1.5",
            "--dsn",
            test_db_uri,
        ]
    )
    out = capsys.readouterr().out
    assert code == 0
    assert MERCHANT in out
    assert "1.5000" in out

    code = await _main(
        ["policy", "show", "--merchant", MERCHANT, "--format", "json", "--dsn", test_db_uri]
    )
    assert code == 0
    assert json.loads(capsys.readouterr().out)["max_zero_price_pct"] == 1.5


async def test_policy_set_requires_at_least_one_threshold(pool, test_db_uri, capsys) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")

    code = await _main(["policy", "set", "--merchant", MERCHANT, "--dsn", test_db_uri])

    assert code == 1
    assert "at least one" in capsys.readouterr().err


async def test_policy_set_rejects_unknown_merchant(pool, test_db_uri, capsys) -> None:
    code = await _main(
        [
            "policy",
            "set",
            "--merchant",
            "m-ghost",
            "--max-deactivated-pct",
            "10",
            "--dsn",
            test_db_uri,
        ]
    )

    assert code == 1
    assert "unknown merchant m-ghost" in capsys.readouterr().err
    async with pool.acquire() as conn:
        count = await conn.fetchval(
            "SELECT count(*) FROM blast_radius_policies WHERE merchant_id = 'm-ghost'"
        )
    assert count == 0
