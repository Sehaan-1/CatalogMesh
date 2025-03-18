"""Schema Evolution Proposal: ranked, deterministic reporting over profiles.

Ranking is a total order — merchant_count desc, occurrence_count desc,
field_path asc — so the same profile data always produces byte-identical
Markdown and JSON (My Planning 010). Cross-merchant frequency leads because
"four independent partners send this field" is the strongest signal that a
canonical attribute is missing.
"""

import json
from dataclasses import dataclass
from typing import Any

import asyncpg

RANK_KEY_MARKDOWN_SAMPLES = 5  # display cap; JSON always carries the full set


@dataclass(frozen=True)
class FieldProfile:
    """One unmapped field's profiled shape, ready for the proposal."""

    rank: int
    field_path: str
    vertical: str
    occurrence_count: int
    null_count: int
    inferred_types: tuple[str, ...]
    merchant_count: int
    cardinality: int
    cardinality_capped: bool
    sample_values: tuple[Any, ...]

    @property
    def null_rate(self) -> float:
        if self.occurrence_count == 0:
            return 0.0
        return self.null_count / self.occurrence_count

    def as_dict(self) -> dict[str, Any]:
        return {
            "rank": self.rank,
            "field_path": self.field_path,
            "vertical": self.vertical,
            "occurrence_count": self.occurrence_count,
            "null_count": self.null_count,
            "null_rate": round(self.null_rate, 6),
            "merchant_count": self.merchant_count,
            "cardinality": self.cardinality,
            "cardinality_capped": self.cardinality_capped,
            "inferred_types": list(self.inferred_types),
            "sample_values": list(self.sample_values),
        }


@dataclass(frozen=True)
class SchemaEvolutionProposal:
    """The ranked proposal for one vertical."""

    vertical: str
    fields: tuple[FieldProfile, ...]

    def as_dict(self) -> dict[str, Any]:
        return {
            "vertical": self.vertical,
            "field_count": len(self.fields),
            "fields": [field.as_dict() for field in self.fields],
        }

    def to_json(self) -> str:
        return json.dumps(self.as_dict(), sort_keys=True, indent=2)

    def to_markdown(self) -> str:
        if not self.fields:
            return (
                f"# Schema Evolution Proposal — {self.vertical}\n\n"
                "No unmapped partner fields profiled for this vertical.\n"
            )
        lines = [
            f"# Schema Evolution Proposal — {self.vertical}",
            "",
            f"{len(self.fields)} unmapped field(s), ranked by merchant_count, "
            "then occurrence_count, then name.",
            "",
            "| # | field | merchants | occurrences | null rate | cardinality "
            "| types | sample values |",
            "|---|---|---|---|---|---|---|---|",
        ]
        for field in self.fields:
            cardinality = (
                f"{field.cardinality}+" if field.cardinality_capped else str(field.cardinality)
            )
            samples = [
                json.dumps(v, sort_keys=True, default=str)
                for v in field.sample_values[:RANK_KEY_MARKDOWN_SAMPLES]
            ]
            if len(field.sample_values) > RANK_KEY_MARKDOWN_SAMPLES:
                samples.append("…")
            lines.append(
                f"| {field.rank} | `{field.field_path}` "
                f"| {field.merchant_count} | {field.occurrence_count} "
                f"| {field.null_rate * 100:.2f}% | {cardinality} "
                f"| {', '.join(field.inferred_types)} "
                f"| {', '.join(f'`{s}`' for s in samples)} |"
            )
        lines.append("")
        return "\n".join(lines)


async def load_field_profiles(conn: asyncpg.Connection, *, vertical: str) -> list[FieldProfile]:
    """Load one vertical's profiles and rank them with the total order."""
    rows = await conn.fetch(
        """
        SELECT field_path, occurrence_count, null_count, inferred_types,
               array_length(merchant_ids, 1) AS merchant_count,
               sample_values, cardinality, cardinality_capped
        FROM schema_gap_profiles
        WHERE vertical = $1
        ORDER BY field_path
        """,
        vertical,
    )
    ranked = sorted(
        rows,
        key=lambda row: (
            -(row["merchant_count"] or 0),
            -int(row["occurrence_count"]),
            str(row["field_path"]),
        ),
    )
    return [
        FieldProfile(
            rank=index + 1,
            field_path=str(row["field_path"]),
            vertical=vertical,
            occurrence_count=int(row["occurrence_count"]),
            null_count=int(row["null_count"]),
            inferred_types=tuple(row["inferred_types"]),
            merchant_count=int(row["merchant_count"] or 0),
            cardinality=int(row["cardinality"]),
            cardinality_capped=bool(row["cardinality_capped"]),
            sample_values=tuple(row["sample_values"]),
        )
        for index, row in enumerate(ranked)
    ]


async def build_schema_evolution_proposal(
    conn: asyncpg.Connection, *, vertical: str
) -> SchemaEvolutionProposal:
    """Profile data -> ranked proposal for one vertical."""
    fields = await load_field_profiles(conn, vertical=vertical)
    return SchemaEvolutionProposal(vertical=vertical, fields=tuple(fields))


__all__ = [
    "FieldProfile",
    "SchemaEvolutionProposal",
    "build_schema_evolution_proposal",
    "load_field_profiles",
]
