"""catalogmesh CLI — on-call operations and reporting.

    catalogmesh runs list      [--status S] [--format table|json]  # blocked inbox
    catalogmesh runs inspect   --run-id <id> [--format table|json] # diff preview
    catalogmesh approve        --run-id <id>    # publish the staged sync to live
    catalogmesh rollback       --run-id <id>    # discard the staged sync
    catalogmesh schema-report  --vertical <v>   # ranked Schema Evolution Proposal
                                                #   [--format md|json]
    catalogmesh dlq list       [--merchant X] [--error-type Y] [--open-only]
                                [--run-id N] [--format table|json]
    catalogmesh dlq replay     --run-id <id> [--dry-run]   # reprocess from raw log
    catalogmesh freshness-check [--max-age-seconds N] [--format table|json]
    catalogmesh policy show    --merchant <id> [--format table|json]
    catalogmesh policy set     --merchant <id> [--max-deactivated-pct 0..100]
                                 [--max-zero-price-pct 0..100] [--max-price-ratio >=1]
                                 [--format table|json]
    catalogmesh csv validate --file <path>  # offline, no DB writes
                                                #   [--vertical v] [--contract-version N]
                                                #   [--format table|json]

approve/rollback each run in a single transaction: either the whole state
transition lands (status + shadow + canonical) or nothing does. Exit codes:
0 success, 1 operational error (wrong state, unknown run; freshness-check
stale merchant), 2 usage error.
"""

import argparse
import asyncio
import json
import os
import sys
from collections.abc import Callable, Sequence
from pathlib import Path

from catalogmesh.contracts import LATEST_VERSION
from catalogmesh.db import create_pool
from catalogmesh.db.repo import DlqErrorType
from catalogmesh.dlq import list_dlq, replay_run
from catalogmesh.guard import (
    BLOCKED_STATUS,
    DEFAULT_RUN_LIST_LIMIT,
    RUN_STATUSES,
    BlastRadiusPolicy,
    RunInspection,
    approve_run,
    get_policy,
    inspect_run,
    list_runs,
    rollback_run,
    set_policy,
    validate_threshold,
)
from catalogmesh.health import DEFAULT_MAX_AGE_SECONDS, merchant_health
from catalogmesh.schema_report import build_schema_evolution_proposal
from catalogmesh.transports.csv_ingestor import CsvValidationReport, validate_csv_file

DSN_ENV = "CATALOGMESH_DATABASE_URL"
VERTICALS = ("restaurant", "supermarket", "pharmacy")


def _add_merchant(command: argparse.ArgumentParser) -> None:
    command.add_argument(
        "--merchant",
        "--merchant-id",
        dest="merchant",
        required=True,
        help="merchant_id whose blast-radius policy is shown/set",
    )


def _threshold_type(field: str) -> Callable[[str], float]:
    """argparse type for one policy field; guard owns the valid range."""

    def parse(raw: str) -> float:
        try:
            value = float(raw)
        except ValueError:
            raise argparse.ArgumentTypeError(f"{field} must be a number, got {raw!r}") from None
        try:
            return validate_threshold(field, value)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(str(exc)) from None

    return parse


def _add_dsn(command: argparse.ArgumentParser) -> None:
    command.add_argument(
        "--dsn",
        default=os.environ.get(DSN_ENV),
        help=f"database DSN (default: ${DSN_ENV})",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="catalogmesh")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("approve", "rollback"):
        command = sub.add_parser(name)
        command.add_argument("--run-id", type=int, required=True)
        _add_dsn(command)
    runs = sub.add_parser("runs", help="blocked-run inbox and pre-approval diff preview")
    runs_sub = runs.add_subparsers(dest="runs_command", required=True)
    runs_list = runs_sub.add_parser("list", help="runs awaiting a decision (default: blocked)")
    runs_list.add_argument(
        "--status",
        choices=(*RUN_STATUSES, "all"),
        default=BLOCKED_STATUS,
        help=f"run status filter (default: {BLOCKED_STATUS})",
    )
    runs_list.add_argument("--limit", type=int, default=DEFAULT_RUN_LIST_LIMIT)
    runs_list.add_argument("--format", choices=("table", "json"), default="table")
    _add_dsn(runs_list)
    runs_inspect = runs_sub.add_parser(
        "inspect", help="one run's diff, thresholds, and tripped rules"
    )
    runs_inspect.add_argument("--run-id", type=int, required=True)
    runs_inspect.add_argument("--format", choices=("table", "json"), default="table")
    _add_dsn(runs_inspect)

    report = sub.add_parser("schema-report")
    report.add_argument("--vertical", required=True, choices=VERTICALS)
    report.add_argument("--format", choices=("md", "json"), default="md")
    _add_dsn(report)

    dlq = sub.add_parser("dlq", help="on-call DLQ triage and replay")
    dlq_sub = dlq.add_subparsers(dest="dlq_command", required=True)
    dlq_list = dlq_sub.add_parser("list", help="typed, filterable DLQ listing")
    dlq_list.add_argument("--merchant", help="restrict to one merchant_id")
    dlq_list.add_argument(
        "--error-type",
        choices=[member.value for member in DlqErrorType],
        help="restrict to one error type",
    )
    dlq_list.add_argument(
        "--open-only",
        action="store_true",
        help="only records not yet replayed (replayed_at IS NULL)",
    )
    dlq_list.add_argument("--run-id", type=int, help="restrict to one ingestion run")
    dlq_list.add_argument("--limit", type=int, default=50)
    dlq_list.add_argument("--format", choices=("table", "json"), default="table")
    _add_dsn(dlq_list)
    dlq_replay = dlq_sub.add_parser(
        "replay", help="reprocess a run's dlq'd payloads from the raw log"
    )
    dlq_replay.add_argument("--run-id", type=int, required=True)
    dlq_replay.add_argument(
        "--dry-run",
        action="store_true",
        help="list what would be replayed; write nothing",
    )
    dlq_replay.add_argument("--format", choices=("table", "json"), default="json")
    _add_dsn(dlq_replay)

    freshness = sub.add_parser("freshness-check", help="per-merchant catalog age vs budget")
    freshness.add_argument(
        "--max-age-seconds",
        type=float,
        default=DEFAULT_MAX_AGE_SECONDS,
        help=f"staleness budget (default: {DEFAULT_MAX_AGE_SECONDS:g})",
    )
    freshness.add_argument("--format", choices=("table", "json"), default="table")
    _add_dsn(freshness)

    csv_cmd = sub.add_parser("csv", help="offline CSV feed checks (no database access)")
    csv_sub = csv_cmd.add_subparsers(dest="csv_command", required=True)
    csv_validate = csv_sub.add_parser(
        "validate", help="stream-validate a file; report row errors, write nothing"
    )
    csv_validate.add_argument("--file", required=True, help="CSV file to validate")
    csv_validate.add_argument("--vertical", choices=VERTICALS, default="supermarket")
    csv_validate.add_argument(
        "--contract-version",
        type=int,
        default=LATEST_VERSION,
        help=f"contract version (default: {LATEST_VERSION})",
    )
    csv_validate.add_argument("--format", choices=("table", "json"), default="table")

    policy = sub.add_parser(
        "policy",
        aliases=["policies"],
        help="per-merchant blast-radius safety thresholds",
    )
    policy_sub = policy.add_subparsers(dest="policy_command", required=True)
    policy_show = policy_sub.add_parser(
        "show", help="effective thresholds for one merchant (defaults if unconfigured)"
    )
    _add_merchant(policy_show)
    policy_show.add_argument("--format", choices=("table", "json"), default="table")
    _add_dsn(policy_show)
    policy_set = policy_sub.add_parser(
        "set", help="update one merchant's thresholds (only given fields change)"
    )
    _add_merchant(policy_set)
    policy_set.add_argument(
        "--max-deactivated-pct",
        type=_threshold_type("max_deactivated_pct"),
        default=None,
        metavar="0..100",
        help="max share of live catalog a sync may deactivate, percent",
    )
    policy_set.add_argument(
        "--max-zero-price-pct",
        type=_threshold_type("max_zero_price_pct"),
        default=None,
        metavar="0..100",
        help="max share of staged items priced at zero, percent",
    )
    policy_set.add_argument(
        "--max-price-ratio",
        type=_threshold_type("max_price_ratio"),
        default=None,
        metavar=">=1",
        help="max new/old price ratio for a modified item",
    )
    policy_set.add_argument("--format", choices=("table", "json"), default="table")
    _add_dsn(policy_set)
    return parser


async def _execute(command: str, run_id: int, dsn: str) -> dict[str, object]:
    pool = await create_pool(dsn)
    try:
        async with pool.acquire() as conn:
            if command == "approve":
                decision = await approve_run(conn, run_id=run_id)
            else:
                decision = await rollback_run(conn, run_id=run_id)
        return decision.as_dict()
    finally:
        await pool.close()


def _format_metric(value: float | None) -> str:
    return "-" if value is None else f"{value:.4f}"


def _render_inspection(inspection: RunInspection) -> str:
    finished = inspection.finished_at.isoformat() if inspection.finished_at else "-"
    lines = [
        f"run {inspection.run_id}: {inspection.merchant_id} ({inspection.source})",
        f"status: {inspection.status}   started: "
        f"{inspection.started_at.isoformat()}   finished: {finished}",
        "",
    ]
    diff = inspection.diff
    if diff is None:
        lines.append("diff: none (run is not blocked; staged rows were already consumed)")
        return "\n".join(lines)
    lines.append(
        f"staged {diff.shadow_count} / live {diff.live_count}   "
        f"added {diff.added_count}   modified {diff.modified_count}   "
        f"deactivated {diff.deactivated_count} ({diff.deactivated_pct:.4f}%)   "
        f"zero_price {diff.zero_price_count} ({diff.zero_price_pct:.4f}%)   "
        f"max_price_ratio {_format_metric(diff.max_price_ratio)}"
    )
    lines.append("")
    rows = [
        [
            rule.rule,
            _format_metric(rule.observed),
            _format_metric(rule.threshold),
            "YES" if rule.tripped else "no",
        ]
        for rule in inspection.rules
    ]
    lines.append(_render_table(("rule", "observed", "threshold", "tripped"), rows))
    lines.append("")
    lines.append(
        f"next: catalogmesh approve --run-id {inspection.run_id} | "
        f"catalogmesh rollback --run-id {inspection.run_id}"
    )
    return "\n".join(lines)


async def _runs_list_command(dsn: str, status: str, limit: int, output_format: str) -> str:
    pool = await create_pool(dsn)
    try:
        async with pool.acquire() as conn:
            runs = await list_runs(
                conn,
                status=None if status == "all" else status,
                limit=limit,
            )
    finally:
        await pool.close()
    if output_format == "json":
        return json.dumps([run.as_dict() for run in runs], indent=2, sort_keys=True)
    if not runs:
        return "no runs match"
    rows = [
        [
            str(run.run_id),
            run.merchant_id,
            run.source,
            run.status,
            str(run.staged_count),
            str(run.live_count),
            run.started_at.isoformat(),
        ]
        for run in runs
    ]
    return _render_table(
        ("run_id", "merchant", "source", "status", "staged", "live", "started_at"),
        rows,
    )


async def _runs_inspect_command(dsn: str, run_id: int, output_format: str) -> str:
    pool = await create_pool(dsn)
    try:
        async with pool.acquire() as conn:
            inspection = await inspect_run(conn, run_id=run_id)
    finally:
        await pool.close()
    if output_format == "json":
        return json.dumps(inspection.as_dict(), indent=2, sort_keys=True)
    return _render_inspection(inspection)


async def _report(vertical: str, dsn: str, output_format: str) -> str:
    pool = await create_pool(dsn)
    try:
        async with pool.acquire() as conn:
            proposal = await build_schema_evolution_proposal(conn, vertical=vertical)
        if output_format == "json":
            return proposal.to_json()
        return proposal.to_markdown()
    finally:
        await pool.close()


def _render_table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    widths = [len(header) for header in headers]
    for row in rows:
        for index, cell in enumerate(row):
            widths[index] = max(widths[index], len(cell))
    header_line = "  ".join(header.ljust(widths[index]) for index, header in enumerate(headers))
    separator = "  ".join("-" * width for width in widths)
    body = ["  ".join(cell.ljust(widths[index]) for index, cell in enumerate(row)) for row in rows]
    return "\n".join([header_line, separator, *body])


async def _dlq_list_command(
    dsn: str,
    merchant: str | None,
    error_type: str | None,
    limit: int,
    output_format: str,
    open_only: bool = False,
    run_id: int | None = None,
) -> str:
    pool = await create_pool(dsn)
    try:
        async with pool.acquire() as conn:
            records = await list_dlq(
                conn,
                merchant_id=merchant,
                error_type=DlqErrorType(error_type) if error_type else None,
                open_only=open_only,
                run_id=run_id,
                limit=limit,
            )
    finally:
        await pool.close()
    if output_format == "json":
        return json.dumps([record.as_dict() for record in records], indent=2, sort_keys=True)
    if not records:
        return "no dlq records match"
    rows = [
        [
            str(record.dlq_id),
            str(record.payload_id),
            record.merchant_id,
            record.error_type,
            record.created_at.isoformat(),
            record.replayed_at.isoformat() if record.replayed_at else "-",
        ]
        for record in records
    ]
    return _render_table(
        ("dlq_id", "payload_id", "merchant", "error_type", "created_at", "replayed_at"),
        rows,
    )


async def _dlq_replay_command(dsn: str, run_id: int, dry_run: bool, output_format: str) -> str:
    pool = await create_pool(dsn)
    try:
        async with pool.acquire() as conn:
            report = await replay_run(conn, run_id=run_id, dry_run=dry_run)
    finally:
        await pool.close()
    if output_format == "json":
        return json.dumps(report.as_dict(), indent=2, sort_keys=True)
    rows = [
        [
            str(outcome.payload_id),
            "+".join(outcome.error_types),
            outcome.result,
            outcome.detail,
        ]
        for outcome in report.outcomes
    ]
    table = (
        _render_table(("payload_id", "error_types", "result", "detail"), rows)
        if rows
        else "no open dlq records for this run"
    )
    counts = report.counts
    summary = (
        f"run {run_id}: {counts['replayed']} replayed, "
        f"{counts['still_invalid']} still_invalid, {counts['stale']} stale"
        + (" (dry-run)" if dry_run else "")
    )
    return f"{table}\n{summary}"


def _policy_payload(merchant_id: str, policy: BlastRadiusPolicy) -> dict[str, object]:
    return {"merchant_id": merchant_id, **policy.as_dict(), "policy": policy.as_dict()}


def _render_policy(merchant_id: str, policy: BlastRadiusPolicy) -> str:
    thresholds = policy.as_dict()
    fields = ("max_deactivated_pct", "max_zero_price_pct", "max_price_ratio")
    rows = [[merchant_id] + [f"{thresholds[field]:.4f}" for field in fields]]
    return _render_table(
        ("merchant", "max_deactivated_pct", "max_zero_price_pct", "max_price_ratio"), rows
    )


async def _policy_show_command(dsn: str, merchant_id: str, output_format: str) -> str:
    pool = await create_pool(dsn)
    try:
        async with pool.acquire() as conn:
            policy = await get_policy(conn, merchant_id)
    finally:
        await pool.close()
    if output_format == "json":
        return json.dumps(_policy_payload(merchant_id, policy), indent=2, sort_keys=True)
    return _render_policy(merchant_id, policy)


async def _policy_set_command(
    dsn: str,
    merchant_id: str,
    output_format: str,
    *,
    max_deactivated_pct: float | None = None,
    max_zero_price_pct: float | None = None,
    max_price_ratio: float | None = None,
) -> str:
    if (
        max_deactivated_pct is None
        and max_zero_price_pct is None
        and max_price_ratio is None
    ):
        raise ValueError(
            "policy set requires at least one of --max-deactivated-pct, "
            "--max-zero-price-pct, --max-price-ratio"
        )
    pool = await create_pool(dsn)
    try:
        async with pool.acquire() as conn:
            known = await conn.fetchval(
                "SELECT 1 FROM merchants WHERE merchant_id = $1", merchant_id
            )
            if known is None:
                raise ValueError(f"unknown merchant {merchant_id}")
            policy = await set_policy(
                conn,
                merchant_id,
                max_deactivated_pct=max_deactivated_pct,
                max_zero_price_pct=max_zero_price_pct,
                max_price_ratio=max_price_ratio,
            )
    finally:
        await pool.close()
    if output_format == "json":
        return json.dumps(_policy_payload(merchant_id, policy), indent=2, sort_keys=True)
    return _render_policy(merchant_id, policy)


async def _freshness_command(
    dsn: str, max_age_seconds: float, output_format: str
) -> tuple[str, int]:
    pool = await create_pool(dsn)
    try:
        async with pool.acquire() as conn:
            health = await merchant_health(conn, max_age_seconds=max_age_seconds)
    finally:
        await pool.close()
    all_fresh = all(entry.fresh for entry in health)
    if output_format == "json":
        payload = {
            "max_age_seconds": max_age_seconds,
            "merchants": [entry.as_dict() for entry in health],
            "all_fresh": all_fresh,
        }
        return json.dumps(payload, indent=2, sort_keys=True), 0 if all_fresh else 1
    rows = [
        [
            entry.merchant_id,
            f"{entry.catalog_age_seconds:.1f}" if entry.catalog_age_seconds is not None else "-",
            str(entry.pending_jobs),
            str(entry.dlq_records),
            "yes" if entry.fresh else "NO",
        ]
        for entry in health
    ]
    table = (
        _render_table(("merchant", "age_s", "pending", "dlq", "fresh"), rows)
        if rows
        else "no merchants registered"
    )
    stale = sum(1 for entry in health if not entry.fresh)
    summary = f"{len(health)} merchant(s), {stale} stale (budget {max_age_seconds:g}s)"
    return f"{table}\n{summary}", 0 if all_fresh else 1


def _render_csv_validation(report: CsvValidationReport) -> str:
    if not report.errors:
        table = "no validation errors"
    else:
        rows = [[str(error.row_number), error.error_type, error.detail] for error in report.errors]
        table = _render_table(("row", "error_type", "detail"), rows)
    if report.is_valid:
        verdict = "valid"
    else:
        verdict = "invalid"
    summary = (
        f"{report.path}: {report.total_rows} row(s), {report.valid_rows} valid, "
        f"{report.invalid_rows} invalid ({verdict}; "
        f"vertical={report.vertical} contract v{report.contract_version})"
    )
    return f"{table}\n{summary}"


def _csv_validate_command(
    path: Path, vertical: str, contract_version: int, output_format: str
) -> tuple[str, int]:
    report = validate_csv_file(path, vertical=vertical, contract_version=contract_version)
    if output_format == "json":
        return json.dumps(report.as_dict(), indent=2, sort_keys=True), 0 if report.is_valid else 1
    return _render_csv_validation(report), 0 if report.is_valid else 1


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    # csv validate is offline: no DSN, no pool, no writes — handle it first.
    if args.command == "csv" and args.csv_command == "validate":
        try:
            output, exit_code = _csv_validate_command(
                Path(args.file), args.vertical, args.contract_version, args.format
            )
        except (OSError, ValueError) as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1
        print(output)
        return exit_code
    if not args.dsn:
        print(f"error: no DSN; pass --dsn or set {DSN_ENV}", file=sys.stderr)
        return 1
    try:
        if args.command == "schema-report":
            output = asyncio.run(_report(args.vertical, args.dsn, args.format))
            print(output)
            return 0
        if args.command == "runs":
            if args.runs_command == "list":
                print(
                    asyncio.run(
                        _runs_list_command(
                            args.dsn,
                            args.status,
                            args.limit,
                            args.format,
                        )
                    )
                )
                return 0
            print(asyncio.run(_runs_inspect_command(args.dsn, args.run_id, args.format)))
            return 0
        if args.command == "dlq":
            if args.dlq_command == "list":
                print(
                    asyncio.run(
                        _dlq_list_command(
                            args.dsn,
                            args.merchant,
                            args.error_type,
                            args.limit,
                            args.format,
                            open_only=args.open_only,
                            run_id=args.run_id,
                        )
                    )
                )
                return 0
            print(
                asyncio.run(_dlq_replay_command(args.dsn, args.run_id, args.dry_run, args.format))
            )
            return 0
        if args.command in {"policy", "policies"} and args.policy_command == "show":
            print(asyncio.run(_policy_show_command(args.dsn, args.merchant, args.format)))
            return 0
        if args.command in {"policy", "policies"} and args.policy_command == "set":
            print(
                asyncio.run(
                    _policy_set_command(
                        args.dsn,
                        args.merchant,
                        args.format,
                        max_deactivated_pct=args.max_deactivated_pct,
                        max_zero_price_pct=args.max_zero_price_pct,
                        max_price_ratio=args.max_price_ratio,
                    )
                )
            )
            return 0
        if args.command == "freshness-check":
            output, exit_code = asyncio.run(
                _freshness_command(args.dsn, args.max_age_seconds, args.format)
            )
            print(output)
            return exit_code
        result = asyncio.run(_execute(args.command, args.run_id, args.dsn))
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
