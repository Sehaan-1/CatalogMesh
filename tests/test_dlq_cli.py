"""On-call CLI: ``dlq list`` (typed triage), ``dlq replay`` (reprocess from
the immutable raw log after an adapter/contract fix), and
``freshness-check`` (per-merchant catalog age vs budget)."""

import asyncio
import json

from catalogmesh.cli import build_parser, main
from catalogmesh.contracts import LATEST_VERSION
from catalogmesh.db.repo import start_run, upsert_canonical
from tests.conftest import enqueue, process_one, seed_merchant, ts

MERCHANT = "m-oncall"
OTHER_MERCHANT = "m-other"

BAD_DOSAGE = {
    "product_code": "NDC-9",
    "name": "Mystery Pill",
    "rx_required": False,
    "active_ingredient": "unknown",
    "dosage": "5 tablets",  # unit outside mg|mcg|g|ml|iu
    "price": "3.33",
}


async def _main(argv: list[str]) -> int:
    """Run the synchronous CLI main() off the test's event loop.

    main() calls asyncio.run() internally, which cannot run inside the
    already-running pytest loop; a worker thread gets its own loop, and the
    CLI opens its own pool there (asyncpg connections are loop-bound).
    """
    return await asyncio.to_thread(main, argv)


async def _seed_dlq(pool, *, merchant_id: str = MERCHANT, key: str = "bad-1") -> int:
    """Open a run, enqueue a payload that fails validation, process it to the
    DLQ, and return the run_id."""
    async with pool.acquire() as conn:
        run_id = await start_run(conn, merchant_id=merchant_id, source="webhook")
    await enqueue(
        pool,
        BAD_DOSAGE,
        idempotency_key=key,
        source_updated_at=ts(1),
        merchant_id=merchant_id,
        run_id=run_id,
    )
    assert await process_one(pool) == "dlq"
    return run_id


async def _dlq_row(pool, key: str = "bad-1"):
    async with pool.acquire() as conn:
        return await conn.fetchrow(
            "SELECT d.replayed_at, p.run_id FROM dlq_records d "
            "JOIN raw_payloads p ON p.payload_id = d.payload_id "
            "WHERE p.idempotency_key = $1",
            key,
        )


# ---------------------------------------------------------------------------
# dlq list
# ---------------------------------------------------------------------------


async def test_dlq_list_table_shows_typed_records(pool, test_db_uri, capsys, monkeypatch) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    await _seed_dlq(pool)
    code = await _main(["dlq", "list", "--dsn", test_db_uri])
    out = capsys.readouterr().out
    assert code == 0
    assert "SCHEMA_MISMATCH" in out
    assert MERCHANT in out
    assert "dlq_id" in out and "replayed_at" in out


async def test_dlq_list_json_and_filters(pool, test_db_uri, capsys) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    await seed_merchant(pool, merchant_id=OTHER_MERCHANT, vertical="pharmacy")
    await _seed_dlq(pool, key="bad-a")
    await _seed_dlq(pool, merchant_id=OTHER_MERCHANT, key="bad-b")

    code = await _main(["dlq", "list", "--dsn", test_db_uri, "--format", "json"])
    records = json.loads(capsys.readouterr().out)
    assert code == 0
    assert len(records) == 2
    assert {
        "dlq_id",
        "payload_id",
        "merchant_id",
        "error_type",
        "created_at",
        "replayed_at",
    } <= set(records[0])

    await _main(
        ["dlq", "list", "--dsn", test_db_uri, "--merchant", OTHER_MERCHANT, "--format", "json"]
    )
    filtered = json.loads(capsys.readouterr().out)
    assert len(filtered) == 1
    assert filtered[0]["merchant_id"] == OTHER_MERCHANT

    await _main(
        ["dlq", "list", "--dsn", test_db_uri, "--error-type", "SCHEMA_MISMATCH", "--format", "json"]
    )
    by_type = json.loads(capsys.readouterr().out)
    assert len(by_type) == 2  # both failures are schema mismatches
    assert {r["error_type"] for r in by_type} == {"SCHEMA_MISMATCH"}


async def test_dlq_list_open_only_excludes_replayed_records(pool, test_db_uri, capsys) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    await _seed_dlq(pool, key="bad-open")
    await _seed_dlq(pool, key="bad-replayed")
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE dlq_records SET replayed_at = now() "
            "WHERE payload_id = (SELECT payload_id FROM raw_payloads WHERE idempotency_key = $1)",
            "bad-replayed",
        )

    # Default listing still shows both open and replayed records.
    await _main(["dlq", "list", "--dsn", test_db_uri, "--format", "json"])
    assert len(json.loads(capsys.readouterr().out)) == 2

    code = await _main(["dlq", "list", "--dsn", test_db_uri, "--open-only", "--format", "json"])
    records = json.loads(capsys.readouterr().out)
    assert code == 0
    assert len(records) == 1
    assert records[0]["replayed_at"] is None


async def test_dlq_list_run_id_filter(pool, test_db_uri, capsys) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    target_run = await _seed_dlq(pool, key="bad-target")
    await _seed_dlq(pool, key="bad-other-run")

    code = await _main(
        [
            "dlq",
            "list",
            "--dsn",
            test_db_uri,
            "--run-id",
            str(target_run),
            "--format",
            "json",
        ]
    )
    records = json.loads(capsys.readouterr().out)
    assert code == 0
    assert len(records) == 1

    # Unknown run matches nothing (empty, not an error), and filters compose.
    await _main(["dlq", "list", "--dsn", test_db_uri, "--run-id", "9999", "--format", "json"])
    assert json.loads(capsys.readouterr().out) == []
    await _main(
        [
            "dlq",
            "list",
            "--dsn",
            test_db_uri,
            "--run-id",
            str(target_run),
            "--open-only",
            "--format",
            "json",
        ]
    )
    assert len(json.loads(capsys.readouterr().out)) == 1


def test_dlq_list_parser_defaults_to_all_records() -> None:
    args = build_parser().parse_args(["dlq", "list"])
    assert args.open_only is False
    assert args.run_id is None


def test_dlq_list_parser_accepts_open_only_and_run_id() -> None:
    args = build_parser().parse_args(["dlq", "list", "--open-only", "--run-id", "7"])
    assert args.open_only is True
    assert args.run_id == 7


async def test_dlq_list_rejects_unknown_error_type() -> None:
    try:
        await _main(["dlq", "list", "--error-type", "NO_SUCH_TYPE", "--dsn", "x"])
    except SystemExit as exc:
        assert exc.code == 2  # argparse usage error
    else:  # pragma: no cover
        raise AssertionError("bad --error-type must exit 2")


# ---------------------------------------------------------------------------
# dlq replay
# ---------------------------------------------------------------------------


async def test_replay_dry_run_plans_but_writes_nothing(pool, test_db_uri, capsys) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    run_id = await _seed_dlq(pool)

    code = await _main(
        ["dlq", "replay", "--run-id", str(run_id), "--dry-run", "--dsn", test_db_uri]
    )
    report = json.loads(capsys.readouterr().out)
    assert code == 0
    assert report["dry_run"] is True
    assert report["counts"]["planned"] == 1
    assert report["counts"]["replayed"] == 0

    row = await _dlq_row(pool)
    assert row["replayed_at"] is None  # nothing was stamped
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM canonical_items") == 0


async def test_replay_without_fix_reports_still_invalid(pool, test_db_uri, capsys) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    run_id = await _seed_dlq(pool)

    await _main(["dlq", "replay", "--run-id", str(run_id), "--dsn", test_db_uri])
    report = json.loads(capsys.readouterr().out)
    assert report["counts"]["still_invalid"] == 1
    assert report["counts"]["replayed"] == 0

    row = await _dlq_row(pool)
    assert row["replayed_at"] is None  # still open for the next attempt


async def test_replay_after_adapter_fix_recovers_payload(
    pool, test_db_uri, capsys, monkeypatch
) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    run_id = await _seed_dlq(pool)

    # The "adapter fix": tablets now map onto a unit the contract accepts.
    monkeypatch.setattr(
        "catalogmesh.contracts.pharmacy.v1.normalize_dosage",
        lambda value: value.strip().lower().replace(" tablets", "mg"),
    )

    await _main(["dlq", "replay", "--run-id", str(run_id), "--dsn", test_db_uri])
    report = json.loads(capsys.readouterr().out)
    assert report["counts"]["replayed"] == 1
    assert report["counts"]["still_invalid"] == 0
    outcome = report["outcomes"][0]
    assert outcome["result"] == "replayed"
    assert outcome["error_types"] == ["SCHEMA_MISMATCH"]

    row = await _dlq_row(pool)
    assert row["replayed_at"] is not None  # marked done, not re-queued
    async with pool.acquire() as conn:
        count = await conn.fetchval(
            "SELECT count(*) FROM canonical_items WHERE merchant_id = $1",
            MERCHANT,
        )
        jobs = await conn.fetchval("SELECT count(*) FROM ingestion_jobs")
    assert count == 1  # recovered directly from the raw log
    assert jobs == 1  # ...without re-enqueueing anything


async def test_replay_is_idempotent_after_success(pool, test_db_uri, capsys, monkeypatch) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    run_id = await _seed_dlq(pool)
    monkeypatch.setattr(
        "catalogmesh.contracts.pharmacy.v1.normalize_dosage",
        lambda value: value.strip().lower().replace(" tablets", "mg"),
    )

    await _main(["dlq", "replay", "--run-id", str(run_id), "--dsn", test_db_uri])
    capsys.readouterr()
    await _main(["dlq", "replay", "--run-id", str(run_id), "--dsn", test_db_uri])
    second = json.loads(capsys.readouterr().out)
    assert second["outcomes"] == []  # replayed records are no longer open
    assert second["counts"]["replayed"] == 0


async def test_replay_unknown_run_is_empty_not_an_error(pool, test_db_uri, capsys) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    code = await _main(["dlq", "replay", "--run-id", "9999", "--dsn", test_db_uri])
    report = json.loads(capsys.readouterr().out)
    assert code == 0
    assert report["outcomes"] == []


# ---------------------------------------------------------------------------
# freshness-check
# ---------------------------------------------------------------------------


async def test_freshness_check_passes_on_healthy_catalog(pool, test_db_uri, capsys) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    async with pool.acquire() as conn:
        await upsert_canonical(
            conn,
            merchant_id=MERCHANT,
            item_key="RX-1",
            contract_version=LATEST_VERSION,
            item={"product_code": "RX-1", "name": "Aspirin", "price": "1.00"},
            source_updated_at=ts(1),
        )

    code = await _main(["freshness-check", "--dsn", test_db_uri])
    out = capsys.readouterr().out
    assert code == 0
    assert MERCHANT in out
    assert "0 stale" in out

    code = await _main(["freshness-check", "--dsn", test_db_uri, "--format", "json"])
    payload = json.loads(capsys.readouterr().out)
    assert code == 0
    assert payload["all_fresh"] is True
    entry = payload["merchants"][0]
    assert entry["fresh"] is True
    assert entry["catalog_age_seconds"] >= 0.0


async def test_freshness_check_fails_on_stale_catalog(pool, test_db_uri, capsys) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    async with pool.acquire() as conn:
        await upsert_canonical(
            conn,
            merchant_id=MERCHANT,
            item_key="RX-1",
            contract_version=LATEST_VERSION,
            item={"product_code": "RX-1", "name": "Aspirin", "price": "1.00"},
            source_updated_at=ts(1),
        )
        await conn.execute("UPDATE canonical_items SET updated_at = now() - interval '3 hours'")

    code = await _main(
        ["freshness-check", "--dsn", test_db_uri, "--max-age-seconds", "60", "--format", "json"]
    )
    payload = json.loads(capsys.readouterr().out)
    assert code == 1  # stale catalog is an operational failure
    assert payload["all_fresh"] is False
    assert payload["merchants"][0]["fresh"] is False
