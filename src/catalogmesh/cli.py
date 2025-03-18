"""catalogmesh CLI — on-call operations and reporting.

    catalogmesh approve        --run-id <id>    # publish the staged sync to live
    catalogmesh rollback       --run-id <id>    # discard the staged sync
    catalogmesh schema-report  --vertical <v>   # ranked Schema Evolution Proposal
                                                #   [--format md|json]
    catalogmesh dlq list       [--merchant X] [--error-type Y] [--format table|json]
    catalogmesh dlq replay     --run-id <id> [--dry-run]   # reprocess from raw log
    catalogmesh freshness-check [--max-age-seconds N] [--format table|json]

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
from collections.abc import Sequence

from catalogmesh.db import create_pool
from catalogmesh.db.repo import DlqErrorType
from catalogmesh.dlq import list_dlq, replay_run
from catalogmesh.guard import approve_run, rollback_run
from catalogmesh.health import DEFAULT_MAX_AGE_SECONDS, merchant_health
from catalogmesh.schema_report import build_schema_evolution_proposal

DSN_ENV = "CATALOGMESH_DATABASE_URL"
VERTICALS = ("restaurant", "supermarket", "pharmacy")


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
) -> str:
    pool = await create_pool(dsn)
    try:
        async with pool.acquire() as conn:
            records = await list_dlq(
                conn,
                merchant_id=merchant,
                error_type=DlqErrorType(error_type) if error_type else None,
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


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if not args.dsn:
        print(f"error: no DSN; pass --dsn or set {DSN_ENV}", file=sys.stderr)
        return 1
    try:
        if args.command == "schema-report":
            output = asyncio.run(_report(args.vertical, args.dsn, args.format))
            print(output)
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
                        )
                    )
                )
                return 0
            print(
                asyncio.run(_dlq_replay_command(args.dsn, args.run_id, args.dry_run, args.format))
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
