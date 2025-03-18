"""Fixture-matrix contract tests: every valid payload validates, every invalid
payload is rejected — across all three verticals and both versions.

The ``v<N>_{valid,invalid}_*`` filename convention doubles as the test's
oracle, so adding a partner payload to ``fixtures/`` automatically extends
coverage (see docs/my-planning/004 for the boundary rules being enforced).
"""

from pathlib import Path

import pytest
from pydantic import ValidationError

from catalogmesh.contracts import get_model
from tests.conftest import all_fixtures, fixture_id, load_fixture

_VERSION_PREFIX = ("v1_", "v2_")


def _parse_fixture_path(path: Path) -> tuple[str, int, bool]:
    """Return (vertical, version, should_validate) from the path convention."""
    vertical = path.parent.name
    stem = path.stem
    if stem.startswith("v1_"):
        version, rest = 1, stem[3:]
    elif stem.startswith("v2_"):
        version, rest = 2, stem[3:]
    else:
        raise AssertionError(f"fixture name must start with v1_ or v2_: {path}")
    if rest.startswith("valid_"):
        should_validate = True
    elif rest.startswith("invalid_"):
        should_validate = False
    else:
        raise AssertionError(f"fixture name must contain valid_ or invalid_: {path}")
    return vertical, version, should_validate


def test_fixture_matrix_covers_all_verticals() -> None:
    fixtures = all_fixtures()
    assert len(fixtures) >= 20, "fixture corpus unexpectedly small"
    verticals = {path.parent.name for path in fixtures}
    assert verticals == {"restaurant", "supermarket", "pharmacy"}
    for path in fixtures:
        _parse_fixture_path(path)  # convention itself is under test


@pytest.mark.parametrize(
    "path",
    all_fixtures(),
    ids=fixture_id,
)
def test_contract_fixture(path: Path) -> None:
    vertical, version, should_validate = _parse_fixture_path(path)
    model = get_model(vertical, version)
    payload = load_fixture(path)

    if should_validate:
        instance = model.model_validate(payload)
        # extra="allow" is load-bearing for the schema-gap profiler: unknown
        # partner keys must survive validation, not be dropped.
        unknown_keys = set(payload) - set(model.model_fields)
        assert unknown_keys <= set(instance.model_extra or {}), (
            f"{path}: unknown partner fields {unknown_keys} were dropped"
        )
    else:
        with pytest.raises(ValidationError):
            model.model_validate(payload)
