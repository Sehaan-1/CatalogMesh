"""Map contract failures onto the dlq_records error taxonomy.

The taxonomy is fixed: SCHEMA_MISMATCH, STALE_EVENT,
INVALID_PRICE, MISSING_GTIN. Classification inspects pydantic error locations
and messages — price fields first-match after a GTIN pass, everything else is
SCHEMA_MISMATCH (the safe default: replayable after a contract fix).
"""

from pydantic import ValidationError

from catalogmesh.db.repo import DlqErrorType

_GTIN = "gtin"
_PRICE = "price"


def _mentions(loc: tuple[object, ...], msg: str, needle: str) -> bool:
    joined = ".".join(str(part) for part in loc).lower()
    return needle in joined or needle in msg.lower()


def classify_validation_error(exc: ValidationError) -> DlqErrorType:
    """Classify a pydantic ValidationError by field location/message.

    Two passes so a payload failing several rules gets a deterministic type:
    GTIN problems win (missing identifier), then price problems, else mismatch.
    """
    errors = exc.errors()
    if any(_mentions(error["loc"], error["msg"], _GTIN) for error in errors):
        return DlqErrorType.MISSING_GTIN
    if any(_mentions(error["loc"], error["msg"], _PRICE) for error in errors):
        return DlqErrorType.INVALID_PRICE
    return DlqErrorType.SCHEMA_MISMATCH


def format_validation_error(exc: ValidationError, *, limit: int = 3) -> str:
    """Compact, loc-annotated detail for dlq_records.error_detail."""
    errors = exc.errors()
    parts = [
        f"{'.'.join(str(part) for part in error.get('loc', ()))}: {error.get('msg', '')}"
        for error in errors[:limit]
    ]
    if len(errors) > limit:
        parts.append(f"... and {len(errors) - limit} more error(s)")
    return "; ".join(parts)
