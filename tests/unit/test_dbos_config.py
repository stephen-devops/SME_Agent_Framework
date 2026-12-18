"""The DBOS configuration always carries an explicit application version (DBOS GO condition 5)."""

from __future__ import annotations

import pytest

from sme_agent_framework.persistence.dbos_adapter import (
    APPLICATION_VERSION_ENV,
    application_version,
    dbos_config,
)


def test_version_comes_from_the_environment() -> None:
    assert application_version({APPLICATION_VERSION_ENV: " v2.3.0 "}) == "v2.3.0"


@pytest.mark.parametrize(
    "environ", [{}, {APPLICATION_VERSION_ENV: ""}, {APPLICATION_VERSION_ENV: "  "}]
)
def test_a_missing_version_stops_the_worker(environ: dict[str, str]) -> None:
    """Never left to DBOS, which would hash the code and strand crashed segments on any change."""
    with pytest.raises(ValueError, match=APPLICATION_VERSION_ENV):
        application_version(environ)


def test_config_sets_the_version_and_worker() -> None:
    config = dbos_config(
        database_url="postgresql://example/db",
        application_version="v2.3.0",
        executor_id="worker-a",
        schema="dbos_s",
    )
    assert config["application_version"] == "v2.3.0"
    assert config["executor_id"] == "worker-a"
    assert config["dbos_system_schema"] == "dbos_s"


def test_config_refuses_an_empty_version() -> None:
    with pytest.raises(ValueError, match="application version"):
        dbos_config(database_url="postgresql://example/db", application_version=" ")
