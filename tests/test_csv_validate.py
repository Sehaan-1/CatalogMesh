"""``csv validate``: offline streaming validation — no ingestion, no DB.

Row numbers are 1-based file lines (header = line 1), so a partner can open
the feed in a spreadsheet and land on the offending row. Exit code 0 means
the file would ingest cleanly, 1 means fix the reported rows first.
"""

import csv
import json
from pathlib import Path

import pytest

from catalogmesh.cli import main
from catalogmesh.contracts.base import gtin_check_digit
from catalogmesh.transports.csv_ingestor import iter_validation_errors, validate_csv_file

FIELDNAMES = ["sku", "name", "gtin", "unit_price", "stock_count"]


def make_gtin(index: int) -> str:
    data = f"590{index:09d}"
    return data + gtin_check_digit(data)


def good_row(index: int) -> dict[str, str]:
    return {
        "sku": f"SKU-{index}",
        "name": f"Product {index}",
        "gtin": make_gtin(index),
        "unit_price": "1.99",
        "stock_count": "3",
    }


def write_csv(path: Path, rows: list[dict[str, str]]) -> Path:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDNAMES)
        writer.writeheader()
        writer.writerows(rows)
    return path


def test_validate_valid_file(tmp_path: Path) -> None:
    path = write_csv(tmp_path / "ok.csv", [good_row(i) for i in range(3)])

    report = validate_csv_file(path)

    assert report.is_valid
    assert (report.total_rows, report.valid_rows, report.invalid_rows) == (3, 3, 0)
    assert report.errors == []


def test_validate_reports_row_numbers_and_types(tmp_path: Path) -> None:
    rows = [
        good_row(1),
        {**good_row(2), "unit_price": "-1.00"},
        {**good_row(3), "gtin": "4006381333932"},
        {**good_row(4), "sku": ""},
    ]
    path = write_csv(tmp_path / "mixed.csv", rows)

    report = validate_csv_file(path)

    assert not report.is_valid
    assert (report.total_rows, report.valid_rows, report.invalid_rows) == (4, 1, 3)
    # header is line 1, so data rows start at line 2
    assert [(e.row_number, e.error_type) for e in report.errors] == [
        (3, "INVALID_PRICE"),
        (4, "MISSING_GTIN"),
        (5, "SCHEMA_MISMATCH"),
    ]
    assert all(e.detail for e in report.errors)


def test_validate_empty_file_reports_missing_header(tmp_path: Path) -> None:
    path = tmp_path / "empty.csv"
    path.write_text("", encoding="utf-8")

    report = validate_csv_file(path)

    assert not report.is_valid
    assert report.total_rows == 0
    assert report.errors[0].row_number == 1
    assert "header" in report.errors[0].detail


def test_validate_header_only_file_is_valid(tmp_path: Path) -> None:
    path = write_csv(tmp_path / "header.csv", [])

    report = validate_csv_file(path)

    assert report.is_valid
    assert report.total_rows == 0


def test_iter_validation_errors_streams_bad_rows_only(tmp_path: Path) -> None:
    path = write_csv(tmp_path / "mixed.csv", [good_row(1), {**good_row(2), "stock_count": "lots"}])

    errors = list(iter_validation_errors(path))

    assert len(errors) == 1
    assert errors[0].row_number == 3
    assert errors[0].error_type == "SCHEMA_MISMATCH"


def test_validate_missing_file_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        validate_csv_file(tmp_path / "nope.csv")


def test_validate_unknown_contract_version_raises(tmp_path: Path) -> None:
    path = write_csv(tmp_path / "ok.csv", [good_row(1)])

    with pytest.raises(ValueError):
        validate_csv_file(path, contract_version=99)


def test_cli_csv_validate_table_exit_codes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("CATALOGMESH_DATABASE_URL", raising=False)  # no DSN needed
    bad = write_csv(tmp_path / "bad.csv", [good_row(1), {**good_row(2), "unit_price": "x"}])
    good = write_csv(tmp_path / "good.csv", [good_row(1)])

    assert main(["csv", "validate", "--file", str(bad)]) == 1
    output = capsys.readouterr().out
    assert "3" in output and "INVALID_PRICE" in output
    assert "1 valid, 1 invalid" in output

    assert main(["csv", "validate", "--file", str(good)]) == 0
    output = capsys.readouterr().out
    assert "no validation errors" in output
    assert "1 row(s), 1 valid, 0 invalid" in output


def test_cli_csv_validate_json(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path = write_csv(tmp_path / "bad.csv", [{**good_row(1), "gtin": "4006381333932"}])

    assert main(["csv", "validate", "--file", str(path), "--format", "json"]) == 1

    payload = json.loads(capsys.readouterr().out)
    assert payload["is_valid"] is False
    assert payload["total_rows"] == 1
    assert payload["errors"] == [
        {
            "row_number": 2,
            "error_type": "MISSING_GTIN",
            "detail": payload["errors"][0]["detail"],
        }
    ]
    assert "gtin" in payload["errors"][0]["detail"]


def test_cli_csv_validate_missing_file_exits_1(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["csv", "validate", "--file", str(tmp_path / "nope.csv")]) == 1
    assert "error:" in capsys.readouterr().err


def test_cli_csv_validate_unknown_version_exits_1(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = write_csv(tmp_path / "ok.csv", [good_row(1)])

    assert (
        main(
            [
                "csv",
                "validate",
                "--file",
                str(path),
                "--contract-version",
                "99",
            ]
        )
        == 1
    )
    assert "error:" in capsys.readouterr().err
