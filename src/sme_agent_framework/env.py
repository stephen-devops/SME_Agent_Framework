"""Loading the local ``.env`` file (database credentials, LLM API keys).

Only entry points call ``load_local_env()``: the test session, the migrations command and the
runbook scripts. Importing the framework never reads ``.env``.

Variables already set in the environment win: ``.env`` only fills in what is missing, as with
Docker Compose. An exported empty value counts as set, so ``SME_DATABASE_URL= uv run pytest``
runs the tests without the database even when ``.env`` names one.
"""

from __future__ import annotations

from pathlib import Path

from dotenv import find_dotenv, load_dotenv


def load_local_env(path: Path | None = None) -> Path | None:
    """Load ``path``, or the nearest ``.env`` in the current directory or above it. Returns the
    file loaded, or None if there was none. Never overrides variables that are already set."""
    found = path if path is not None else Path(p) if (p := find_dotenv(usecwd=True)) else None
    if found is None or not found.is_file():
        return None
    load_dotenv(found, override=False)
    return found
