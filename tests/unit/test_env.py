"""Loading the local .env: fills in missing variables, never overrides set ones."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from sme_agent_framework.env import load_local_env

KEY = "SME_TEST_ENV_VALUE"


@pytest.fixture
def env_file(tmp_path: Path) -> Path:
    path = tmp_path / ".env"
    path.write_text(f"# comment\n{KEY}=from-dotenv\n")
    return path


def test_fills_in_a_missing_variable(env_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(KEY, raising=False)
    assert load_local_env(env_file) == env_file
    assert os.environ[KEY] == "from-dotenv"
    monkeypatch.delenv(KEY)


def test_exported_value_wins(env_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(KEY, "from-shell")
    load_local_env(env_file)
    assert os.environ[KEY] == "from-shell"


def test_exported_empty_value_wins(env_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # SME_DATABASE_URL= uv run pytest: the database tests are skipped despite .env.
    monkeypatch.setenv(KEY, "")
    load_local_env(env_file)
    assert os.environ[KEY] == ""


def test_finds_the_nearest_env_from_the_current_directory(
    env_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sub = env_file.parent / "a" / "b"
    sub.mkdir(parents=True)
    monkeypatch.chdir(sub)
    monkeypatch.delenv(KEY, raising=False)
    assert load_local_env() == env_file
    monkeypatch.delenv(KEY)


def test_missing_file_loads_nothing(tmp_path: Path) -> None:
    assert load_local_env(tmp_path / ".env") is None
