# Adoption record: versions and licences

Required by Phase 1 task T1 (Reconciliation note, Section 5) and Impl. Appendix C ("Adoption record").
Recorded 9 December 2026. Re-check licence terms whenever a component is upgraded or a new one is adopted
(Design v3.1, Section 6.4).

## Source of truth for versions

| What | Where it is pinned |
|---|---|
| Python interpreter | `.python-version` (exact patch); `requires-python` in `pyproject.toml` (3.12 line) |
| Direct Python dependencies | `pyproject.toml`, exact `==` pins |
| All Python dependencies, including transitive ones | `uv.lock` |
| Postgres server | Not pinned in the repository: the server runs on an adjacent machine; its version is recorded under *Pinned platform components* below |
| pip-compatible export | `requirements.txt`, `requirements-dev.txt`, generated from `uv.lock` (see below) |

Install or update the environment from the lockfile:

```bash
UV_PROJECT_ENVIRONMENT=.sme_agent_frmwk_venv uv sync          # runtime + dev group
uv export --no-hashes --no-dev --no-emit-project -o requirements.txt
uv export --no-hashes --only-group dev --no-emit-project -o requirements-dev.txt
```

## Pinned platform components

| Component | Version | Licence | Notes |
|---|---|---|---|
| CPython | 3.12.16 | PSF-2.0 | Managed by uv |
| PostgreSQL | 18.7 | PostgreSQL Licence | Minor release of 12 Nov 2026. Runs on an adjacent machine and is managed outside this repository; the framework connects through `SME_DATABASE_URL` in the local `.env`. 19.0 (19 Nov 2026) not adopted: too new for DBOS validation. Check the server's version (`SELECT version();`) and update this row whenever the server is upgraded. |
| uv | 0.13.13 | MIT OR Apache-2.0 | Build backend `uv_build` pinned `>=0.13.13,<0.14.0` |

## Direct runtime dependencies

| Package | Version | Licence | Role |
|---|---|---|---|
| pydantic-ai-slim[anthropic,openai,dbos] | 2.79.0 | MIT | Agent runtime, capabilities, deferred tools, `DBOSDurability` |
| dbos | 3.7.0 | MIT | Durable execution (T9 experiment) |
| psycopg[binary] | 3.3.10 | **LGPL-3.0-only** | Postgres driver (see note 1) |
| pydantic | 2.14.4 | MIT | Contracts and configuration |
| pyyaml | 6.0.4 | MIT | YAML configuration files |
| python-dotenv | 1.2.4 | BSD-3-Clause | Local API keys for real-model runs |

## Direct dev dependencies

| Package | Version | Licence |
|---|---|---|
| pytest | 9.2.0 | MIT |
| pytest-cov | 7.1.0 | MIT |
| time-machine | 3.6.0 | MIT |
| testcontainers[postgres] | 4.15.0 | Apache-2.0 |
| ruff | 0.17.6 | MIT |
| mypy | 2.4.1 | MIT |
| types-PyYAML | 6.0.12.20261206 | Apache-2.0 |

## Transitive dependencies (from `uv.lock`)

| Package | Version | Licence |
|---|---|---|
| annotated-types | 0.8.0 | MIT |
| anthropic | 2.18.0 | Apache-2.0 |
| anyio | 4.16.0 | MIT |
| ast-serialize | 0.13.1 | MIT |
| certifi | 2026.11.20 | MPL-2.0 |
| charset-normalizer | 3.5.3 | MIT |
| click | 8.5.1 | BSD-3-Clause |
| coverage | 7.18.0 | Apache-2.0 |
| croniter | 7.0.0 | MIT |
| docker | 7.2.0 | Apache-2.0 |
| docstring-parser | 0.18.0 | MIT |
| genai-prices | 0.3.0 | MIT |
| greenlet | 3.5.6 | MIT AND PSF-2.0 |
| griffelib | 2.4.1 | ISC |
| h11 | 0.16.0 | MIT |
| httpcore2 | 2.18.1 | BSD-3-Clause |
| httpx2 | 2.18.1 | BSD-3-Clause |
| idna | 3.21 | BSD-3-Clause |
| iniconfig | 2.3.1 | MIT |
| jiter | 0.19.0 | MIT |
| librt | 0.17.0 | MIT |
| logfire-api | 6.2.0 | MIT |
| mypy-extensions | 1.2.0 | MIT |
| openai | 3.66.0 | Apache-2.0 |
| opentelemetry-api | 1.46.1 | Apache-2.0 |
| packaging | 26.4 | Apache-2.0 OR BSD-2-Clause |
| pathspec | 1.1.1 | MPL-2.0 |
| pluggy | 1.7.0 | MIT |
| psycopg-binary | 3.3.10 | LGPL-3.0-only |
| pydantic-core | 2.50.5 | MIT |
| pydantic-graph | 2.79.0 | MIT |
| pygments | 2.21.0 | BSD-2-Clause |
| python-dateutil | 4.0.0 | BSD-3-Clause |
| regex | 2026.12.8 | Apache-2.0 AND CNRI-Python |
| requests | 2.34.2 | Apache-2.0 |
| sniffio | 1.3.1 | MIT OR Apache-2.0 |
| sqlalchemy | 2.1.10 | MIT |
| tiktoken | 0.14.0 | MIT |
| truststore | 0.10.5 | MIT |
| typing-extensions | 4.16.0 | PSF-2.0 |
| typing-inspection | 0.4.5 | MIT |
| tzdata | 2026.6 | Apache-2.0 |
| urllib3 | 2.8.0 | MIT |
| wrapt | 2.5.2 | BSD-2-Clause |

Platform-only entries in the lockfile, not installed on Linux: colorama 0.4.6 (BSD-3-Clause, Windows),
pywin32 312 (PSF-2.0, Windows), httpx2-jsfetch 1.0 (Pyodide).

Licences were read from installed package metadata (`License-Expression`, or the licence classifier
where no expression is given) and have not been independently audited.

## Notes

1. **psycopg is LGPL-3.0-only** (as are the bundled libpq binaries in `psycopg-binary`). It is used
   unmodified as an imported library, which LGPL permits in proprietary software, but because the
   framework is TUS background IP licensed to clients (Design v3.1, Section 3.7), TUS's technology
   transfer office should confirm this before the first voucher handover. An alternative is
   `psycopg2` (also LGPL) or `asyncpg` (Apache-2.0); DBOS needs a SQLAlchemy-compatible driver.
2. **MPL-2.0** (certifi, pathspec) is file-level copyleft; it only matters if those files are modified.
3. LLM provider terms, model IDs and regions are not yet fixed (Reconciliation note, Section 6,
   "Model and region"). Record them here when the first real-model run is made.
4. Still to record in this file as Phase 1 proceeds (Impl. Appendix C): DBOS replay test results (T9),
   audit design review (T6) and the go / no-go on DBOS (T10).
