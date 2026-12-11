"""Shared fixtures. The Postgres fixtures (``dsn``, ``admin``, ``schema``) serve the integration
and recovery tests and skip unless ``SME_DATABASE_URL`` is set. Each test that asks for ``schema``
gets a fresh, uniquely named schema with the migrations applied, dropped afterwards, so tests never
touch ``public`` or each other."""

from __future__ import annotations

import os
import secrets
import shutil
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import psycopg
import pytest
import yaml
from psycopg import sql

from sme_agent_framework.applications import credit_control
from sme_agent_framework.connectors.catalogue import ToolRegistry, phase1_registry
from sme_agent_framework.core.models import Risk
from sme_agent_framework.env import load_local_env
from sme_agent_framework.persistence.migrations import apply_migrations

EXAMPLE_CONFIG = Path(credit_control.__file__).parent / "config"

# Pydantic AI prints a banner on first use; keep test output clean.
os.environ.setdefault("PYDANTIC_AI_NO_BANNER", "1")

# The repository's local .env (SME_DATABASE_URL, API keys). Exported variables win, so
# ``SME_DATABASE_URL= uv run pytest`` still runs without the database.
load_local_env(Path(__file__).resolve().parents[1] / ".env")


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def registry() -> ToolRegistry:
    return phase1_registry()


@pytest.fixture
def catalogue(registry: ToolRegistry) -> dict[str, Risk]:
    """Writable copy of the Phase 1 catalogue, so a test can add a tool."""
    return dict(registry.catalogue())


@pytest.fixture
def config_root(tmp_path: Path) -> Path:
    """A writable copy of the example credit-control configuration."""
    root = tmp_path / "config"
    shutil.copytree(EXAMPLE_CONFIG, root)
    return root


@pytest.fixture
def edit_yaml(config_root: Path) -> Callable[[str, Callable[[dict[str, Any]], None]], None]:
    """Load a YAML file under the config root, apply ``change`` to it in place, write it back."""

    def edit(relative: str, change: Callable[[dict[str, Any]], None]) -> None:
        path = config_root / relative
        data = yaml.safe_load(path.read_text())
        change(data)
        path.write_text(yaml.safe_dump(data, sort_keys=False))

    return edit


# --- Postgres ---------------------------------------------------------------------------------

AsyncConn = psycopg.AsyncConnection[tuple[Any, ...]]


@pytest.fixture(scope="session")
def dsn() -> str:
    url = os.environ.get("SME_DATABASE_URL")
    if not url:
        pytest.skip("SME_DATABASE_URL is not set")
    return url


@pytest.fixture
async def admin(dsn: str) -> AsyncIterator[AsyncConn]:
    """A connection as the login user (a superuser on the Phase 1 dev server), autocommit."""
    async with await psycopg.AsyncConnection.connect(
        dsn, connect_timeout=5, autocommit=True
    ) as conn:
        yield conn


@pytest.fixture
async def schema(admin: AsyncConn) -> AsyncIterator[str]:
    name = f"sme_test_{secrets.token_hex(6)}"
    await apply_migrations(admin, schema=name)
    await admin.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(name)))
    try:
        yield name
    finally:
        # A test may have switched to a restricted role, or left a transaction failed.
        await admin.rollback()
        await admin.execute(sql.SQL("RESET ROLE"))
        await admin.execute(sql.SQL("RESET search_path"))
        await admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))
