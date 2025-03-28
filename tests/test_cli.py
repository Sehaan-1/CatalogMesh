"""CLI contract tests: `catalogmesh approve|rollback --run-id` transition a
blocked run atomically — all-or-nothing, proven by injecting a mid-commit
failure."""

import asyncio
import json

import pytest

from catalogmesh.cli import main
from catalogmesh.db import create_pool
from catalogmesh.db.repo import ensure_merchant, start_run, upsert_canonical, upsert_shadow
from catalogmesh.guard import BLOCKED_STATUS, finalize_run
from tests.conftest import ts

MERCHANT = "m-super"

TRUNCATE_SQL = (
    "TRUNCATE ingestion_jobs, dlq_records, shadow_items, canonical_items, "
    "schema_gap_profiles, raw_payloads, ingestion_runs, merchants "
    "RESTART IDENTITY CASCADE"
)


def run_async(coro):
    """Sync tests drive async helpers on their own short-lived loop."""
    return asyncio.run(coro)


async def _reset_and_seed(uri: str) -> None:
    pool = await create_pool(uri)
    try:
        async with pool.acquire() as conn:
            await conn.execute(TRUNCATE_SQL)
            await ensure_merchant(conn, merchant_id=MERCHANT, vertical="supermarket", name="Super")
    finally:
        await pool.close()


async def _make_blocked_run(uri: str) -> int:
    """Live k0..k3 @2.00; a staged CSV run carries only k0@9.00 (75%
    wipeout) → finalize blocks it. Returns the blocked run_id."""
    pool = await create_pool(uri)
    try:
        async with pool.acquire() as conn:
            for index in range(4):
                key = f"k{index}"
                await upsert_canonical(
                    conn,
                    merchant_id=MERCHANT,
                    item_key=key,
                    contract_version=2,
                    item={"sku": key, "unit_price": "2.00"},
                    source_updated_at=ts(9),
                )
            run_id = await start_run(conn, merchant_id=MERCHANT, source="csv")
            await upsert_shadow(
                conn,
                run_id=run_id,
                merchant_id=MERCHANT,
                item_key="k0",
                contract_version=2,
                item={"sku": "k0", "unit_price": "9.00"},
                source_updated_at=ts(12),
            )
            decision = await finalize_run(conn, run_id=run_id)
            assert decision.status == BLOCKED_STATUS
            return int(run_id)
    finally:
        await pool.close()


async def _state(uri: str) -> dict:
    pool = await create_pool(uri)
    try:
        async with pool.acquire() as conn:
            prices = {
                row["item_key"]: row["price"]
                for row in await conn.fetch(
                    "SELECT item_key, item->>'unit_price' AS price "
                    "FROM canonical_items ORDER BY item_key"
                )
            }
            return {
                "status": await conn.fetchval(
                    "SELECT status FROM ingestion_runs ORDER BY run_id DESC LIMIT 1"
                ),
                "shadow": int(await conn.fetchval("SELECT count(*) FROM shadow_items")),
                "prices": prices,
            }
    finally:
        await pool.close()


@pytest.fixture
def blocked_uri(test_db_uri: str) -> str:
    """Fresh database containing exactly one blocked run."""
    run_async(_reset_and_seed(test_db_uri))
    run_async(_make_blocked_run(test_db_uri))
    return test_db_uri


def test_cli_approve_publishes_and_transitions_state(
    blocked_uri: str, capsys: pytest.CaptureFixture[str]
) -> None:
    # discover the blocked run id
    async def _run_id() -> int:
        pool = await create_pool(blocked_uri)
        try:
            async with pool.acquire() as conn:
                return int(
                    await conn.fetchval(
                        "SELECT run_id FROM ingestion_runs "
                        "WHERE status = 'blocked_pending_approval'"
                    )
                )
        finally:
            await pool.close()

    run_id = run_async(_run_id())
    exit_code = main(["approve", "--run-id", str(run_id), "--dsn", blocked_uri])

    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["run_id"] == run_id
    assert payload["status"] == "approved"

    state = run_async(_state(blocked_uri))
    assert state["status"] == "approved"
    assert state["shadow"] == 0  # consumed by the publish
    assert state["prices"]["k0"] == "9.00"  # staged change landed
    assert state["prices"]["k1"] == "2.00"  # everything else untouched


def test_cli_rollback_discards_without_touching_live(
    blocked_uri: str, capsys: pytest.CaptureFixture[str]
) -> None:
    async def _run_id() -> int:
        pool = await create_pool(blocked_uri)
        try:
            async with pool.acquire() as conn:
                return int(
                    await conn.fetchval(
                        "SELECT run_id FROM ingestion_runs "
                        "WHERE status = 'blocked_pending_approval'"
                    )
                )
        finally:
            await pool.close()

    run_id = run_async(_run_id())
    exit_code = main(["rollback", "--run-id", str(run_id), "--dsn", blocked_uri])

    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "rolled_back"

    state = run_async(_state(blocked_uri))
    assert state["status"] == "rolled_back"
    assert state["shadow"] == 0
    assert all(price == "2.00" for price in state["prices"].values())


def test_cli_rejects_transition_from_wrong_state(
    blocked_uri: str, capsys: pytest.CaptureFixture[str]
) -> None:
    async def _run_id() -> int:
        pool = await create_pool(blocked_uri)
        try:
            async with pool.acquire() as conn:
                return int(
                    await conn.fetchval(
                        "SELECT run_id FROM ingestion_runs "
                        "WHERE status = 'blocked_pending_approval'"
                    )
                )
        finally:
            await pool.close()

    run_id = run_async(_run_id())
    assert main(["rollback", "--run-id", str(run_id), "--dsn", blocked_uri]) == 0
    capsys.readouterr()

    # second transition from a consumed state fails cleanly, state unchanged
    exit_code = main(["approve", "--run-id", str(run_id), "--dsn", blocked_uri])

    assert exit_code == 1
    assert "rolled_back" in capsys.readouterr().err
    state = run_async(_state(blocked_uri))
    assert state["status"] == "rolled_back"
    assert all(price == "2.00" for price in state["prices"].values())


def test_cli_approve_is_atomic_under_mid_commit_failure(
    blocked_uri: str, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    """Inject a fault into the commit step: the whole approve must roll back
    — status, shadow, and live all exactly as before."""
    import catalogmesh.guard as guard_mod

    async def _run_id() -> int:
        pool = await create_pool(blocked_uri)
        try:
            async with pool.acquire() as conn:
                return int(
                    await conn.fetchval(
                        "SELECT run_id FROM ingestion_runs "
                        "WHERE status = 'blocked_pending_approval'"
                    )
                )
        finally:
            await pool.close()

    run_id = run_async(_run_id())
    before = run_async(_state(blocked_uri))

    async def boom(conn, run_id: int) -> None:
        raise ValueError("simulated commit fault")

    monkeypatch.setattr(guard_mod, "_commit_shadow_to_live", boom)
    exit_code = main(["approve", "--run-id", str(run_id), "--dsn", blocked_uri])

    assert exit_code == 1
    assert "simulated commit fault" in capsys.readouterr().err
    after = run_async(_state(blocked_uri))
    assert after == before  # nothing partially applied
    assert after["status"] == BLOCKED_STATUS
    assert after["shadow"] == 1
    assert after["prices"]["k0"] == "2.00"


def _blocked_run_id(uri: str) -> int:
    async def _fetch() -> int:
        pool = await create_pool(uri)
        try:
            async with pool.acquire() as conn:
                return int(
                    await conn.fetchval(
                        "SELECT run_id FROM ingestion_runs "
                        "WHERE status = 'blocked_pending_approval'"
                    )
                )
        finally:
            await pool.close()

    return run_async(_fetch())


def test_cli_runs_list_shows_blocked_inbox(
    blocked_uri: str, capsys: pytest.CaptureFixture[str]
) -> None:
    exit_code = main(["runs", "list", "--status", BLOCKED_STATUS, "--dsn", blocked_uri])

    assert exit_code == 0
    lines = capsys.readouterr().out.strip().splitlines()
    assert lines[0].startswith("run_id  merchant")
    columns = lines[2].split()
    assert columns[0] == str(_blocked_run_id(blocked_uri))
    assert columns[1:6] == [MERCHANT, "csv", BLOCKED_STATUS, "1", "4"]


def test_cli_runs_list_json_and_status_filter(
    blocked_uri: str, capsys: pytest.CaptureFixture[str]
) -> None:
    exit_code = main(["runs", "list", "--format", "json", "--dsn", blocked_uri])
    payload = json.loads(capsys.readouterr().out)

    assert exit_code == 0
    assert len(payload) == 1
    assert payload[0]["merchant_id"] == MERCHANT
    assert payload[0]["staged_count"] == 1
    assert payload[0]["live_count"] == 4

    assert main(["runs", "list", "--status", "completed", "--dsn", blocked_uri]) == 0
    assert capsys.readouterr().out.strip() == "no runs match"

    assert main(["runs", "list", "--status", "all", "--dsn", blocked_uri]) == 0
    assert BLOCKED_STATUS in capsys.readouterr().out


def test_cli_runs_inspect_renders_diff_and_tripped_rules(
    blocked_uri: str, capsys: pytest.CaptureFixture[str]
) -> None:
    run_id = _blocked_run_id(blocked_uri)
    exit_code = main(["runs", "inspect", "--run-id", str(run_id), "--dsn", blocked_uri])
    output = capsys.readouterr().out

    assert exit_code == 0
    assert f"run {run_id}: {MERCHANT} (csv)" in output
    assert f"status: {BLOCKED_STATUS}" in output
    assert "staged 1 / live 4" in output
    assert "deactivated 3 (75.0000%)" in output
    assert "deactivated_pct" in output
    assert "75.0000" in output
    assert "25.0000" in output
    assert "YES" in output
    assert f"catalogmesh approve --run-id {run_id}" in output


def test_cli_runs_inspect_json_carries_policy_and_verdicts(
    blocked_uri: str, capsys: pytest.CaptureFixture[str]
) -> None:
    run_id = _blocked_run_id(blocked_uri)
    exit_code = main(
        [
            "runs",
            "inspect",
            "--run-id",
            str(run_id),
            "--format",
            "json",
            "--dsn",
            blocked_uri,
        ]
    )
    payload = json.loads(capsys.readouterr().out)

    assert exit_code == 0
    assert payload["status"] == BLOCKED_STATUS
    assert payload["diff"]["live_count"] == 4
    assert payload["diff"]["shadow_count"] == 1
    assert payload["diff"]["deactivated_count"] == 3
    assert payload["policy"]["max_deactivated_pct"] == 25.0
    assert payload["tripped"] == ["deactivated_pct", "max_price_ratio"]
    assert [rule["rule"] for rule in payload["rules"]] == [
        "deactivated_pct",
        "zero_price_pct",
        "max_price_ratio",
    ]


def test_cli_runs_inspect_after_rollback_has_no_preview(
    blocked_uri: str, capsys: pytest.CaptureFixture[str]
) -> None:
    run_id = _blocked_run_id(blocked_uri)
    assert main(["rollback", "--run-id", str(run_id), "--dsn", blocked_uri]) == 0
    capsys.readouterr()

    exit_code = main(["runs", "inspect", "--run-id", str(run_id), "--dsn", blocked_uri])
    output = capsys.readouterr().out

    assert exit_code == 0
    assert "status: rolled_back" in output
    assert "diff: none" in output


def test_cli_runs_inspect_rejects_unknown_run(
    blocked_uri: str, capsys: pytest.CaptureFixture[str]
) -> None:
    exit_code = main(["runs", "inspect", "--run-id", "999", "--dsn", blocked_uri])

    assert exit_code == 1
    assert "unknown run 999" in capsys.readouterr().err


def test_cli_requires_dsn(capsys: pytest.CaptureFixture[str], monkeypatch) -> None:
    monkeypatch.delenv("CATALOGMESH_DATABASE_URL", raising=False)
    exit_code = main(["approve", "--run-id", "1"])
    assert exit_code == 1
    assert "no DSN" in capsys.readouterr().err


def test_cli_schema_report_md_and_json(
    test_db_uri: str, capsys: pytest.CaptureFixture[str]
) -> None:
    from catalogmesh.db import create_pool as _pool
    from catalogmesh.profiler import record_extra_profile

    async def _seed() -> None:
        await _reset_and_seed(test_db_uri)
        pool = await _pool(test_db_uri)
        try:
            async with pool.acquire() as conn:
                for merchant in ("m1", "m2", "m3", "m4"):
                    await record_extra_profile(
                        conn,
                        vertical="pharmacy",
                        merchant_id=merchant,
                        extras={"cold_chain_required": True},
                    )
                await record_extra_profile(
                    conn,
                    vertical="pharmacy",
                    merchant_id="m1",
                    extras={"storage_temp": "2-8C"},
                )
        finally:
            await pool.close()

    run_async(_seed())

    exit_md = main(["schema-report", "--vertical", "pharmacy", "--dsn", test_db_uri])
    markdown = capsys.readouterr().out
    assert exit_md == 0
    assert markdown.startswith("# Schema Evolution Proposal — pharmacy")
    assert markdown.index("`cold_chain_required`") < markdown.index(
        "`storage_temp`"
    )  # 4 merchants ranks above 1

    exit_json = main(
        [
            "schema-report",
            "--vertical",
            "pharmacy",
            "--format",
            "json",
            "--dsn",
            test_db_uri,
        ]
    )
    payload = json.loads(capsys.readouterr().out)
    assert exit_json == 0
    assert payload["vertical"] == "pharmacy"
    assert payload["field_count"] == 2
    assert [f["field_path"] for f in payload["fields"]] == [
        "cold_chain_required",
        "storage_temp",
    ]
    assert payload["fields"][0]["merchant_count"] == 4


def test_cli_schema_report_rejects_unknown_vertical(
    test_db_uri: str,
) -> None:
    with pytest.raises(SystemExit) as excinfo:  # argparse usage error
        main(["schema-report", "--vertical", "grocery", "--dsn", test_db_uri])
    assert excinfo.value.code == 2
