"""Postgres connectivity and authentication check, required before T6 (audit table).

Set the connection string in ``SME_DATABASE_URL``, for example::

    export SME_DATABASE_URL=postgresql://sme:<password>@<host>:5432/sme
    pytest -m integration tests/integration/test_postgres_connection.py

The tests are skipped, not failed, when ``SME_DATABASE_URL`` is unset, so the unit suite runs
without a database (the ``dsn`` fixture is in conftest.py). Development credentials only (Phase 1 holds no client data).
"""

from __future__ import annotations

from collections.abc import Iterator

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

pytestmark = pytest.mark.integration

PINNED_MAJOR = 18  # deployment/docker-compose.yaml: postgres:18.7
CONNECT_TIMEOUT = 5  # seconds


@pytest.fixture
def conn(dsn: str) -> Iterator[psycopg.Connection[tuple[object, ...]]]:
    with psycopg.connect(dsn, connect_timeout=CONNECT_TIMEOUT) as connection:
        yield connection


def test_authenticates_as_configured_user(
    dsn: str, conn: psycopg.Connection[tuple[object, ...]]
) -> None:
    expected = conninfo_to_dict(dsn)
    row = conn.execute("SELECT current_user, current_database()").fetchone()
    assert row == (expected["user"], expected["dbname"])


def test_server_is_pinned_major_version(conn: psycopg.Connection[tuple[object, ...]]) -> None:
    assert conn.info.server_version // 10000 == PINNED_MAJOR, conn.info.server_version


def test_round_trip_in_rolled_back_transaction(
    conn: psycopg.Connection[tuple[object, ...]],
) -> None:
    # A temporary table, rolled back: nothing is left on the server.
    with conn.transaction(force_rollback=True):
        conn.execute("CREATE TEMP TABLE sme_conn_check (id int PRIMARY KEY, body jsonb)")
        conn.execute(
            "INSERT INTO sme_conn_check VALUES (%s, %s::jsonb)", (1, '{"amount": "1840.00"}')
        )
        row = conn.execute("SELECT body->>'amount' FROM sme_conn_check WHERE id = 1").fetchone()
        assert row == ("1840.00",)


def test_wrong_password_is_rejected(dsn: str) -> None:
    wrong = make_conninfo(dsn, password="definitely-not-the-password")
    with pytest.raises(psycopg.OperationalError, match="password authentication failed"):
        psycopg.connect(wrong, connect_timeout=CONNECT_TIMEOUT).close()
