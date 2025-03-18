"""The one-command demo: all three verticals ingest end-to-end, publish
through the gate, and report a fresh catalog with zero DLQ records."""

import asyncio

import asyncpg

from catalogmesh.demo import main as demo_main

TRUNCATE_SQL = (
    "TRUNCATE ingestion_jobs, dlq_records, shadow_items, canonical_items, "
    "schema_gap_profiles, raw_payloads, ingestion_runs, merchants "
    "RESTART IDENTITY CASCADE"
)


async def _reset(dsn: str) -> None:
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(TRUNCATE_SQL)
    finally:
        await conn.close()


def test_demo_once_runs_three_verticals_end_to_end(test_db_uri, capsys) -> None:
    # Shared session database: clear it so the printed report is deterministic.
    asyncio.run(_reset(test_db_uri))

    code = demo_main(["--once", "--dsn", test_db_uri, "--keep-data"])
    out = capsys.readouterr().out

    assert code == 0
    for merchant in ("demo-restaurant", "demo-supermarket", "demo-pharmacy"):
        assert merchant in out
    assert out.count("yes") >= 3  # every merchant reports fresh
    assert "dlq records total: 0" in out
    assert "applied migrations" not in out  # schema was already current
