"""On-call CLI: ``policy show`` (effective blast-radius thresholds per merchant)."""

import asyncio
import json

from catalogmesh.cli import build_parser, main
from catalogmesh.guard import set_policy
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
