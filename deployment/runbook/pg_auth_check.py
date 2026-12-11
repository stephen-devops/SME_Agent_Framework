"""Two Postgres authentication flows for checking the server's authentication logs.

Flow 1 (expected to PASS) logs in with the credentials in ``SME_DATABASE_URL`` (from the
environment, or else from the local ``.env``).
Flow 2 (expected to FAIL) uses the same user, host and database with a wrong password.

Each flow sets ``application_name`` (sme-auth-check-pass / sme-auth-check-fail) and prints its UTC
start time, so the matching server log lines are easy to find. Successful logins only appear in
the log if the server has ``log_connections`` enabled; failed ones are logged by default.

    uv run python deployment/runbook/pg_auth_check.py
"""

from __future__ import annotations

import os
import sys
from datetime import UTC, datetime

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from sme_agent_framework.env import load_local_env

WRONG_PASSWORD = "sme-auth-check-wrong-password"


def flow(label: str, conninfo: str, app_name: str, *, expect_success: bool) -> bool:
    started = datetime.now(UTC).isoformat(timespec="milliseconds")
    print(f"[{started}] {label}: connecting (application_name={app_name})")
    try:
        with psycopg.connect(conninfo, connect_timeout=5, application_name=app_name) as conn:
            row = conn.execute(
                "SELECT current_user, current_database(), pg_backend_pid(),"
                " inet_client_addr(), current_setting('log_connections')"
            ).fetchone()
        assert row is not None
        user, db, pid, client, log_connections = row
        print(
            f"    connected as {user} to {db}; backend pid {pid}; server sees client {client};"
            f" log_connections={log_connections}"
        )
        succeeded = True
    except psycopg.OperationalError as exc:
        print(f"    refused: {str(exc).strip().splitlines()[-1]}")
        succeeded = False
    ok = succeeded == expect_success
    print(
        f"    {'as expected' if ok else 'UNEXPECTED'}: expected {'PASS' if expect_success else 'FAIL'}"
    )
    return ok


def main() -> int:
    load_local_env()
    dsn = os.environ.get("SME_DATABASE_URL")
    if not dsn:
        print("set SME_DATABASE_URL", file=sys.stderr)
        return 2
    target = conninfo_to_dict(dsn)
    print(
        f"server {target.get('host')}:{target.get('port', 5432)} user {target.get('user')}"
        f" database {target.get('dbname')}\n"
    )
    results = [
        flow("Flow 1 (valid password)", dsn, "sme-auth-check-pass", expect_success=True),
        flow(
            "Flow 2 (wrong password)",
            make_conninfo(dsn, password=WRONG_PASSWORD),
            "sme-auth-check-fail",
            expect_success=False,
        ),
    ]
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
