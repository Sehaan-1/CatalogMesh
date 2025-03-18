"""Incremental capture of unmapped partner fields.

After every successful validation, the worker hands the model's ``model_extra``
here: keys the canonical contract does not map are exactly the schema gaps we
track. Combining happens under a per-row lock inside one transaction, so
concurrent workers cannot lose counts, and the whole capture is O(extras)
statements — payloads without extras cost nothing (My Planning 010).
"""

import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import asyncpg

# Distinct non-null values kept per field: exact cardinality up to the cap,
# then ">= cap" (capped flag) — enum-shaped fields stay exact, ID-shaped
# fields honestly report they were truncated.
SAMPLE_CAP = 100


@dataclass(frozen=True)
class ExtraObservation:
    """One payload's view of one unmapped field."""

    field_path: str
    is_null: bool
    type_tag: str
    sample: Any  # JSON-native value (None when null); used for cardinality


def infer_type(value: Any) -> str:
    """Tag a JSON value with a stable type name (bool before int!)."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    return type(value).__name__


def _json_safe(value: Any) -> Any:
    """Round-trip through JSON so stored samples are always serializable."""
    return json.loads(json.dumps(value, default=str))


def observe_extras(extras: Mapping[str, Any]) -> list[ExtraObservation]:
    """Convert one payload's extras into per-field observations (sorted)."""
    observations: list[ExtraObservation] = []
    for field_path in sorted(extras):
        value = extras[field_path]
        is_null = value is None
        observations.append(
            ExtraObservation(
                field_path=field_path,
                is_null=is_null,
                type_tag=infer_type(value),
                sample=None if is_null else _json_safe(value),
            )
        )
    return observations


def combine_samples(
    old: list[Any], new: list[Any], *, cap: int = SAMPLE_CAP
) -> tuple[list[Any], bool, int]:
    """Union distinct samples -> (stored, capped, cardinality).

    Distinctness is by JSON representation, not Python equality: ``True`` and
    ``1`` stay different values (as they are in JSONB), and unhashable dict
    samples are fine. Deterministic: sorted by JSON text, first ``cap`` kept;
    once the union exceeds the cap the flag sticks forever (the stored set is
    lossy from then on, so cardinality honestly reports ">= cap").
    """
    by_repr: dict[str, Any] = {}
    for value in [*old, *new]:
        by_repr[json.dumps(value, sort_keys=True, default=str)] = value
    capped = len(by_repr) > cap
    stored = [by_repr[key] for key in sorted(by_repr)][:cap]
    return stored, capped, len(stored)


async def record_extra_profile(
    conn: asyncpg.Connection,
    *,
    vertical: str,
    merchant_id: str,
    extras: Mapping[str, Any],
) -> None:
    """Combine one payload's extras into schema_gap_profiles (atomic per field).

    Called from the worker after validation; a payload without extras is a
    no-op, so ingestion without gaps pays nothing.
    """
    if not extras:
        return
    observations = observe_extras(extras)
    async with conn.transaction():
        for observation in observations:
            await conn.execute(
                """
                INSERT INTO schema_gap_profiles (vertical, field_path)
                VALUES ($1, $2)
                ON CONFLICT (vertical, field_path) DO NOTHING
                """,
                vertical,
                observation.field_path,
            )
            row = await conn.fetchrow(
                """
                SELECT occurrence_count, null_count, inferred_types,
                       merchant_ids, sample_values, cardinality_capped
                FROM schema_gap_profiles
                WHERE vertical = $1 AND field_path = $2
                FOR UPDATE
                """,
                vertical,
                observation.field_path,
            )
            assert row is not None  # inserted above in the same transaction

            types = sorted(set(row["inferred_types"]) | {observation.type_tag})
            merchants = sorted(set(row["merchant_ids"]) | {merchant_id})
            old_samples = list(row["sample_values"])
            new_samples = [] if observation.is_null else [observation.sample]
            samples, capped, cardinality = combine_samples(old_samples, new_samples)
            null_delta = 1 if observation.is_null else 0

            await conn.execute(
                """
                UPDATE schema_gap_profiles
                SET occurrence_count = occurrence_count + 1,
                    null_count = null_count + $3,
                    inferred_types = $4::text[],
                    merchant_ids = $5::text[],
                    sample_values = $6::jsonb,
                    cardinality = $7,
                    cardinality_capped = $8,
                    last_seen_at = now()
                WHERE vertical = $1 AND field_path = $2
                """,
                vertical,
                observation.field_path,
                null_delta,
                types,
                merchants,
                samples,
                cardinality,
                capped or bool(row["cardinality_capped"]),
            )


__all__ = [
    "ExtraObservation",
    "SAMPLE_CAP",
    "infer_type",
    "combine_samples",
    "observe_extras",
    "record_extra_profile",
]
