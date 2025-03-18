"""Apply versioned SQL migrations in filename order, idempotently.

Each ``migrations/*.sql`` file runs exactly once, inside a transaction, and is
recorded in ``schema_migrations``. Re-running is a no-op; a failed migration
rolls back and is not recorded, so fixing the file and re-running is safe.
"""

from pathlib import Path

import asyncpg

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"

_SCHEMA_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS schema_migrations (
        version    TEXT PRIMARY KEY,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
"""


async def apply_pending_migrations(conn: asyncpg.Connection) -> list[str]:
    """Apply pending migrations; return the versions applied (empty if none)."""
    await conn.execute(_SCHEMA_TABLE_SQL)
    applied = {
        record["version"] for record in await conn.fetch("SELECT version FROM schema_migrations")
    }
    pending = sorted(path for path in MIGRATIONS_DIR.glob("*.sql") if path.stem not in applied)
    completed: list[str] = []
    for path in pending:
        sql = path.read_text(encoding="utf-8")
        async with conn.transaction():
            await conn.execute(sql)
            await conn.execute("INSERT INTO schema_migrations (version) VALUES ($1)", path.stem)
        completed.append(path.stem)
    return completed


async def applied_versions(conn: asyncpg.Connection) -> list[str]:
    """Return versions already recorded as applied, sorted."""
    await conn.execute(_SCHEMA_TABLE_SQL)
    records = await conn.fetch("SELECT version FROM schema_migrations ORDER BY version")
    return [record["version"] for record in records]
