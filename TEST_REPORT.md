# AsyncForge verification report — 2026-12-17

## GitHub Actions evidence

The public repository's current workflow runs on pushes to `main` and pull requests targeting `main`. It uses synthetic task data and an isolated PostgreSQL 16 service; the optional benchmark is disabled by default.

| Run | Commit | Result | Observed checks |
|---|---|---|---|
| [Main workflow #6](https://github.com/emirhankaya-AFK/asyncforge-task-engine/actions/runs/50081633259) | `4d8b90193f6efe80b8c357342d47d2f687852323` | Passed | Ruff, compileall, unit tests, isolated PostgreSQL acceptance |
| [CLI PR #7](https://github.com/emirhankaya-AFK/asyncforge-task-engine/actions/runs/50083866800) | `adfa9036a1401716406b0d77b542dfba30912fa8` | Passed | Ruff, compileall, 8 unit tests, migration/schema verification, 8 PostgreSQL integration tests, HTTP/worker acceptance, isolated PostgreSQL outage recovery |

For PR #7, the HTTP/worker acceptance reported both `/health/live` and `/health/ready` as HTTP 200. The outage test reported 1 passed. Logs include non-failing Starlette/httpx and GitHub Actions Node deprecation warnings.

## Local checks

- `python -m compileall -q src tests migrations benchmarks`: passed.
- `git diff --check`: passed.
- Local pytest and Ruff were unavailable in the initial workspace; the PR's GitHub Actions run above executed them successfully.

## Not measured or claimed

- The optional 1,000-job benchmark was not run; no throughput or latency figures are claimed.
- No production deployment, high availability, external integrations, or production SLA has been validated.
- The passing PostgreSQL checks prove the isolated CI acceptance path, not production operations or backup/restore guarantees.
- The CLI only reads queue/job/attempt metadata. It does not return task payloads or results and does not perform cancel/replay operations.
