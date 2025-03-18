"""Connection pool factory with the JSONB codec every repository relies on.

Without the codec, asyncpg refuses Python ``dict`` parameters for ``jsonb``
columns and returns ``str`` on reads — centralizing the codec here means no
caller can accidentally get the untyped variant.
"""

import json
from typing import Any

import asyncpg


async def _init_connection(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec(
        "jsonb",
        encoder=json.dumps,
        decoder=json.loads,
        schema="pg_catalog",
    )


async def create_pool(dsn: str, *, min_size: int = 4, max_size: int = 10) -> asyncpg.Pool:
    """Create a pool whose connections speak dict <-> JSONB natively."""
    return await asyncpg.create_pool(
        dsn,
        min_size=min_size,
        max_size=max_size,
        init=_init_connection,
    )


def encode_jsonb(value: Any) -> str:
    """json.dumps for ad-hoc statements that bypass the pool codec."""
    return json.dumps(value)
