"""Minimal SQL migration runner (T6).

Applies ``deployment/migrations/NNNN_name.sql`` files in order, each in its own transaction, into
one schema, and records them in ``schema_migrations`` so each runs once. Enough for Phase 1;
Phase 2 can adopt a migration tool if the schema grows.

Run against the server in ``SME_DATABASE_URL``::

    python -m sme_agent_framework.persistence.migrations [--schema NAME]
"""

from __future__ import annotations

import argparse
import asyncio
import os
import re
from pathlib import Path

import psycopg
from psycopg import sql

from sme_agent_framework.env import load_local_env

# Repository layout (src/sme_agent_framework/persistence/migrations.py -> repo root).
MIGRATIONS_DIR = Path(__file__).resolve().parents[3] / "deployment" / "migrations"

_FILE_RE = re.compile(r"^(\d{4})_[a-z0-9_]+\.sql$")
_SCHEMA_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")

# Serialises migration runs across processes (an arbitrary, fixed key).
_MIGRATION_LOCK_KEY = 0x534D4501


def check_schema_name(schema: str) -> str:
    """Schema names are plain lower-case identifiers, so they are safe in connection options."""
    if not _SCHEMA_RE.fullmatch(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    return schema


def migration_files(directory: Path = MIGRATIONS_DIR) -> list[Path]:
    files = sorted(p for p in directory.glob("*.sql"))
    bad = [p.name for p in files if not _FILE_RE.fullmatch(p.name)]
    if bad:
        raise ValueError(f"migration files must be named NNNN_name.sql: {', '.join(bad)}")
    versions = [p.name[:4] for p in files]
    if len(set(versions)) != len(versions):
        raise ValueError("two migration files share a version number")
    return files


async def apply_migrations(
    conn: psycopg.AsyncConnection[tuple[object, ...]],
    *,
    schema: str = "public",
    directory: Path = MIGRATIONS_DIR,
) -> list[str]:
    """Create ``schema`` if needed and apply pending migrations into it. Returns those applied."""
    check_schema_name(schema)
    files = migration_files(directory)
    applied: list[str] = []
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(%s)", (_MIGRATION_LOCK_KEY,))
        await conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
        await conn.execute(sql.SQL("SET LOCAL search_path TO {}").format(sql.Identifier(schema)))
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " version text PRIMARY KEY,"
            " name text NOT NULL,"
            " applied_at timestamptz NOT NULL DEFAULT now())"
        )
        cur = await conn.execute("SELECT version FROM schema_migrations")
        done = {row[0] for row in await cur.fetchall()}
        for path in files:
            version = path.name[:4]
            if version in done:
                continue
            async with conn.transaction():
                await conn.execute(path.read_text(encoding="utf-8").encode("utf-8"))
                await conn.execute(
                    "INSERT INTO schema_migrations (version, name) VALUES (%s, %s)",
                    (version, path.name),
                )
            applied.append(path.name)
    return applied


async def _main(schema: str) -> None:
    dsn = os.environ.get("SME_DATABASE_URL")
    if not dsn:
        raise SystemExit("set SME_DATABASE_URL")
    async with await psycopg.AsyncConnection.connect(dsn, connect_timeout=10) as conn:
        applied = await apply_migrations(conn, schema=schema)
    print(f"schema {schema}: " + (", ".join(applied) if applied else "up to date"))


def main() -> None:
    load_local_env()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--schema", default="public")
    args = parser.parse_args()
    asyncio.run(_main(check_schema_name(args.schema)))


if __name__ == "__main__":
    main()
