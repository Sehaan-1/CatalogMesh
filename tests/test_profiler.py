"""Schema-gap profiler: multi-merchant capture of unmapped fields, exact
counts/types, capped cardinality, ingestion-speed budget, and deterministic
Schema Evolution Proposals."""

import json
import time

from catalogmesh.db.repo import BatchRow, enqueue_payload, enqueue_payload_batch
from catalogmesh.profiler import (
    SAMPLE_CAP,
    combine_samples,
    infer_type,
    record_extra_profile,
)
from catalogmesh.schema_report import build_schema_evolution_proposal
from catalogmesh.worker import run_worker
from tests.conftest import seed_merchant, ts

PHARMACY_MERCHANTS = ("m-p1", "m-p2", "m-p3")


def pharmacy_payload(code: str, **extras) -> dict:
    payload = {
        "product_code": code,
        "name": f"Drug {code}",
        "rx_required": False,
        "active_ingredient": "ibuprofen",
        "dosage": "200mg",
        "price": "5.99",
    }
    payload.update(extras)
    return payload


async def _profile_row(pool, vertical: str, field_path: str) -> dict | None:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM schema_gap_profiles WHERE vertical = $1 AND field_path = $2",
            vertical,
            field_path,
        )
    return dict(row) if row else None


async def _enqueue_one(pool, merchant_id: str, payload: dict, key: str) -> None:
    async with pool.acquire() as conn:
        await enqueue_payload(
            conn,
            merchant_id=merchant_id,
            payload=payload,
            idempotency_key=key,
            source_updated_at=ts(12),
        )


# ---------------------------------------------------------------------------
# capture through the real worker (multi-merchant, done-when)
# ---------------------------------------------------------------------------


async def test_unmapped_fields_profiled_across_merchants(pool) -> None:
    """Three pharmacy partners + one restaurant: counts, types, merchants,
    nulls, and vertical isolation all exact after a worker pass."""
    for merchant in PHARMACY_MERCHANTS:
        await seed_merchant(pool, merchant_id=merchant, vertical="pharmacy")
    await seed_merchant(pool, merchant_id="m-r1", vertical="restaurant")

    # m-p1: cold_chain twice (true/false) + storage_temp on the second
    await _enqueue_one(pool, "m-p1", pharmacy_payload("A1", cold_chain_required=True), "p1a")
    await _enqueue_one(
        pool,
        "m-p1",
        pharmacy_payload("A2", cold_chain_required=False, storage_temp="2-8C"),
        "p1b",
    )
    # m-p2: cold_chain + a null storage_temp (null_rate signal)
    await _enqueue_one(
        pool,
        "m-p2",
        pharmacy_payload("B1", cold_chain_required=True, storage_temp=None),
        "p2a",
    )
    # m-p3: cold_chain only
    await _enqueue_one(pool, "m-p3", pharmacy_payload("C1", cold_chain_required=True), "p3a")
    # restaurant merchant: different vertical, different field
    await _enqueue_one(
        pool,
        "m-r1",
        {
            "item_id": "r1",
            "name": "Burger",
            "price": "8.99",
            "meal_periods": ["lunch"],
            "prep_lead_time_mins": 12,
        },
        "r1a",
    )

    stats = await run_worker(pool, stop_when_idle=True, poll_interval=0.01)
    assert stats.applied == 5

    cold = await _profile_row(pool, "pharmacy", "cold_chain_required")
    assert cold is not None
    assert cold["occurrence_count"] == 4
    assert cold["null_count"] == 0
    assert list(cold["inferred_types"]) == ["bool"]
    assert sorted(cold["merchant_ids"]) == list(PHARMACY_MERCHANTS)
    assert list(cold["sample_values"]) == [False, True]
    assert cold["cardinality"] == 2
    assert cold["cardinality_capped"] is False

    temp = await _profile_row(pool, "pharmacy", "storage_temp")
    assert temp is not None
    assert temp["occurrence_count"] == 2
    assert temp["null_count"] == 1  # one partner sent explicit null
    assert list(temp["inferred_types"]) == ["null", "string"]
    assert sorted(temp["merchant_ids"]) == ["m-p1", "m-p2"]
    assert list(temp["sample_values"]) == ["2-8C"]  # nulls are not samples
    assert temp["cardinality"] == 1

    prep = await _profile_row(pool, "restaurant", "prep_lead_time_mins")
    assert prep is not None
    assert prep["occurrence_count"] == 1
    assert list(prep["inferred_types"]) == ["int"]
    assert list(prep["merchant_ids"]) == ["m-r1"]

    # vertical isolation: no cross-contamination
    assert await _profile_row(pool, "supermarket", "cold_chain_required") is None
    assert await _profile_row(pool, "restaurant", "cold_chain_required") is None


async def test_staged_csv_extras_are_profiled_too(pool, tmp_path) -> None:
    """The staged (poll/csv) worker path profiles exactly like the direct one."""
    import csv as csv_mod

    await seed_merchant(pool, merchant_id="m-s1", vertical="supermarket")
    path = tmp_path / "gap.csv"
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv_mod.DictWriter(
            handle,
            fieldnames=["sku", "name", "gtin", "unit_price", "stock_count", "aisle"],
        )
        writer.writeheader()
        writer.writerow(
            {
                "sku": "S1",
                "name": "Chocolate",
                "gtin": "4006381333931",
                "unit_price": "2.49",
                "stock_count": "5",
                "aisle": "snacks",
            }
        )
        writer.writerow(
            {
                "sku": "S2",
                "name": "Chips",
                "gtin": "5901234123457",
                "unit_price": "1.99",
                "stock_count": "9",
                "aisle": "snacks",
            }
        )

    from catalogmesh.transports import CsvIngestor

    report = await CsvIngestor(pool=pool, merchant_id="m-s1").ingest_file(path)
    assert report.accepted == 2
    await run_worker(pool, stop_when_idle=True, poll_interval=0.01)

    aisle = await _profile_row(pool, "supermarket", "aisle")
    assert aisle is not None
    assert aisle["occurrence_count"] == 2
    assert list(aisle["inferred_types"]) == ["string"]
    assert list(aisle["sample_values"]) == ["snacks"]
    assert list(aisle["merchant_ids"]) == ["m-s1"]


async def test_invalid_payloads_are_not_profiled(pool) -> None:
    """DLQ'd payloads never produce a model — and therefore no profile row."""
    await seed_merchant(pool, merchant_id="m-p1", vertical="pharmacy")
    await _enqueue_one(
        pool,
        "m-p1",
        {  # invalid dosage -> worker DLQs it
            "product_code": "BAD",
            "name": "x",
            "rx_required": False,
            "active_ingredient": "y",
            "dosage": "twice daily",
            "price": "1.00",
            "mystery_field": 1,
        },
        "bad-1",
    )
    stats = await run_worker(pool, stop_when_idle=True, poll_interval=0.01)
    assert stats.dlq == 1
    assert await _profile_row(pool, "pharmacy", "mystery_field") is None


# ---------------------------------------------------------------------------
# type inference, caps, determinism of the combine itself
# ---------------------------------------------------------------------------


def test_infer_type_tags_stable_names() -> None:
    assert infer_type(None) == "null"
    assert infer_type(True) == "bool"  # bool before int!
    assert infer_type(3) == "int"
    assert infer_type(1.5) == "float"
    assert infer_type("x") == "string"
    assert infer_type([1]) == "array"
    assert infer_type({"a": 1}) == "object"


def test_combine_samples_caps_deterministically() -> None:
    many = [f"v{i:03d}" for i in range(SAMPLE_CAP + 50)]
    stored, capped, cardinality = combine_samples([], many)
    assert capped is True
    assert cardinality == SAMPLE_CAP
    assert len(stored) == SAMPLE_CAP
    assert stored == sorted(stored)  # deterministic, truncated prefix

    # re-combining the same set never changes the stored sample
    again, capped2, card2 = combine_samples(stored, many)
    assert (again, capped2, card2) == (stored, True, SAMPLE_CAP)

    # mixed types sort by (type name, json) without raising
    mixed, _, _ = combine_samples([1, "a"], [None if False else True, 2.5])
    assert mixed is not None and len(mixed) == 4


async def test_high_cardinality_field_reports_capped(pool) -> None:
    await seed_merchant(pool, merchant_id="m-p1", vertical="pharmacy")
    # 150 distinct serial numbers -> cardinality sticks at the cap
    for index in range(SAMPLE_CAP + 50):
        await _enqueue_one(
            pool,
            "m-p1",
            pharmacy_payload(f"P{index}", lot_serial=f"LOT-{index:04d}"),
            f"lot-{index}",
        )
    stats = await run_worker(pool, stop_when_idle=True, poll_interval=0.01)
    assert stats.applied == SAMPLE_CAP + 50

    row = await _profile_row(pool, "pharmacy", "lot_serial")
    assert row is not None
    assert row["cardinality"] == SAMPLE_CAP
    assert row["cardinality_capped"] is True
    assert len(row["sample_values"]) == SAMPLE_CAP
    assert list(row["sample_values"]) == sorted(
        row["sample_values"], key=lambda v: (type(v).__name__, v)
    )  # deterministic stored order for string samples


async def test_ingestion_speed_budget_with_profiling(pool) -> None:
    """400 payloads × 2 extras: profiling must stay O(extras) per payload —
    a generous wall-clock budget catches pathological (scan-per-payload)
    regressions while staying CI-safe."""
    await seed_merchant(pool, merchant_id="m-p1", vertical="pharmacy")
    rows = [
        BatchRow(
            payload=pharmacy_payload(f"T{i}", cold_chain_required=bool(i % 2), storage_temp="2-8C"),
            idempotency_key=f"perf-{i}",
            source_updated_at=ts(12),
        )
        for i in range(400)
    ]
    async with pool.acquire() as conn:
        result = await enqueue_payload_batch(
            conn, merchant_id="m-p1", contract_version=1, rows=rows
        )
    assert len(result.created) == 400

    started = time.monotonic()
    stats = await run_worker(pool, stop_when_idle=True, poll_interval=0.01)
    elapsed = time.monotonic() - started

    assert stats.applied == 400
    assert elapsed < 15.0, f"worker took {elapsed:.1f}s for 400 profiled payloads"
    cold = await _profile_row(pool, "pharmacy", "cold_chain_required")
    assert cold is not None
    assert cold["occurrence_count"] == 400  # accuracy preserved under speed


# ---------------------------------------------------------------------------
# Schema Evolution Proposal: ranking + determinism
# ---------------------------------------------------------------------------


async def _seed_report_profiles(pool) -> None:
    async with pool.acquire() as conn:
        # 4 merchants, 10 occurrences — but field_b wins the tie on occurrences
        for merchant in ("m1", "m2", "m3", "m4"):
            await record_extra_profile(
                conn,
                vertical="pharmacy",
                merchant_id=merchant,
                extras={"cold_chain_required": True},
            )
        for _ in range(6):
            await record_extra_profile(
                conn,
                vertical="pharmacy",
                merchant_id="m1",
                extras={"cold_chain_required": False},
            )
        # field_b: same 4 merchants, more occurrences -> rank 1
        for merchant in ("m1", "m2", "m3", "m4"):
            await record_extra_profile(
                conn,
                vertical="pharmacy",
                merchant_id=merchant,
                extras={"storage_temp": "2-8C"},
            )
        for _ in range(20):
            await record_extra_profile(
                conn,
                vertical="pharmacy",
                merchant_id="m2",
                extras={"storage_temp": None},
            )
        # single-merchant, low frequency -> last, alphabetical tiebreak
        await record_extra_profile(
            conn,
            vertical="pharmacy",
            merchant_id="m1",
            extras={"zzz_pack_note": "handle with care"},
        )
        await record_extra_profile(
            conn,
            vertical="pharmacy",
            merchant_id="m1",
            extras={"aaa_legacy_flag": 1},
        )


async def test_proposal_ranking_is_deterministic(pool) -> None:
    await seed_merchant(pool, merchant_id="m1", vertical="pharmacy")
    await _seed_report_profiles(pool)

    async with pool.acquire() as conn:
        first = await build_schema_evolution_proposal(conn, vertical="pharmacy")
        second = await build_schema_evolution_proposal(conn, vertical="pharmacy")

    # total order: merchant_count desc, occurrence_count desc, name asc
    order = [f.field_path for f in first.fields]
    assert order == [
        "storage_temp",  # 4 merchants, 24 occurrences
        "cold_chain_required",  # 4 merchants, 10 occurrences
        "aaa_legacy_flag",  # 1 merchant — name beats zzz alphabetically
        "zzz_pack_note",
    ]
    assert [f.rank for f in first.fields] == [1, 2, 3, 4]
    assert first == second  # identical structure on repeated builds
    assert first.to_json() == second.to_json()  # byte-identical JSON
    assert first.to_markdown() == second.to_markdown()  # byte-identical Markdown

    storage = first.fields[0]
    assert storage.merchant_count == 4
    assert storage.occurrence_count == 24
    assert storage.null_count == 20
    assert abs(storage.null_rate - 20 / 24) < 1e-9
    assert list(storage.inferred_types) == ["null", "string"]
    assert list(storage.sample_values) == ["2-8C"]

    markdown = first.to_markdown()
    assert markdown.startswith("# Schema Evolution Proposal — pharmacy")
    assert markdown.index("`storage_temp`") < markdown.index("`cold_chain_required`")
    assert "| 1 | `storage_temp` | 4 | 24 | 83.33% |" in markdown


async def test_proposal_json_shape_and_empty_vertical(pool) -> None:
    await seed_merchant(pool, merchant_id="m1", vertical="pharmacy")
    async with pool.acquire() as conn:
        empty = await build_schema_evolution_proposal(conn, vertical="supermarket")
        proposal = await build_schema_evolution_proposal(conn, vertical="pharmacy")
        await record_extra_profile(
            conn,
            vertical="pharmacy",
            merchant_id="m1",
            extras={"cold_chain_required": True},
        )
        filled = await build_schema_evolution_proposal(conn, vertical="pharmacy")

    assert empty.fields == ()
    assert "No unmapped partner fields" in empty.to_markdown()
    assert json.loads(empty.to_json())["fields"] == []

    assert proposal.fields == ()  # nothing recorded yet
    payload = json.loads(filled.to_json())
    assert payload["vertical"] == "pharmacy"
    assert payload["field_count"] == 1
    field = payload["fields"][0]
    assert field["rank"] == 1
    assert field["field_path"] == "cold_chain_required"
    assert field["merchant_count"] == 1
    assert field["occurrence_count"] == 1
    assert field["null_rate"] == 0.0
    assert field["cardinality"] == 1
    assert field["inferred_types"] == ["bool"]
    assert field["sample_values"] == [True]
