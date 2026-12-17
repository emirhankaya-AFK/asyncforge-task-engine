"""Read-only operator commands for inspecting an AsyncForge queue."""
from __future__ import annotations

import argparse
import json
import os
import sys
import uuid

from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError

from asyncforge.db import Attempt, Job, session_factory


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="asyncforge", description="Inspect an AsyncForge task queue")
    subparsers = parser.add_subparsers(dest="command", required=True)

    status = subparsers.add_parser("status", help="show queue totals by state")
    status.add_argument("--queue", help="limit totals to one queue")

    jobs = subparsers.add_parser("jobs", help="list recent jobs")
    jobs.add_argument("--state", choices=("queued", "running", "succeeded", "dead", "cancelled"))
    jobs.add_argument("--queue", help="limit results to one queue")
    jobs.add_argument("--limit", type=int, default=20, help="number of jobs to show (1-100)")

    show = subparsers.add_parser("show", help="show one job and its attempt history")
    show.add_argument("job_id", help="job UUID")
    return parser


def _job_dict(job: Job) -> dict:
    return {
        "id": str(job.id),
        "task_type": job.task_type,
        "queue": job.queue,
        "state": job.state,
        "priority": job.priority,
        "run_at": job.run_at.isoformat(),
        "attempts": job.attempts,
        "max_attempts": job.max_attempts,
        "last_error_code": job.last_error_code,
        "replay_of": str(job.replay_of) if job.replay_of else None,
        "created_at": job.created_at.isoformat(),
        "updated_at": job.updated_at.isoformat(),
    }


def _status(queue: str | None) -> dict:
    with session_factory().begin() as db:
        statement = select(Job.state, func.count()).group_by(Job.state).order_by(Job.state)
        if queue:
            statement = statement.where(Job.queue == queue)
        counts = {state: count for state, count in db.execute(statement)}
        total_statement = select(func.count()).select_from(Job)
        if queue:
            total_statement = total_statement.where(Job.queue == queue)
        return {"queue": queue or "all", "total": db.scalar(total_statement) or 0, "states": counts}


def _jobs(state: str | None, queue: str | None, limit: int) -> list[dict]:
    with session_factory().begin() as db:
        statement = select(Job)
        if state:
            statement = statement.where(Job.state == state)
        if queue:
            statement = statement.where(Job.queue == queue)
        rows = db.scalars(statement.order_by(Job.created_at.desc(), Job.id).limit(limit)).all()
        return [_job_dict(job) for job in rows]


def _show(job_id: uuid.UUID) -> dict | None:
    with session_factory().begin() as db:
        job = db.get(Job, job_id)
        if job is None:
            return None
        attempts = db.scalars(
            select(Attempt).where(Attempt.job_id == job_id).order_by(Attempt.attempt_no)
        ).all()
        return {
            "job": _job_dict(job),
            "attempts": [
                {
                    "attempt_no": attempt.attempt_no,
                    "lease_generation": attempt.lease_generation,
                    "worker_id": attempt.worker_id,
                    "outcome": attempt.outcome,
                    "error_code": attempt.error_code,
                    "started_at": attempt.started_at.isoformat(),
                    "finished_at": attempt.finished_at.isoformat() if attempt.finished_at else None,
                }
                for attempt in attempts
            ],
        }


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.command == "jobs" and not 1 <= args.limit <= 100:
        _parser().error("--limit must be between 1 and 100")
    if args.command == "show":
        try:
            args.job_id = uuid.UUID(args.job_id)
        except ValueError:
            _parser().error("job_id must be a valid UUID")

    if not os.environ.get("DATABASE_URL"):
        print("error: DATABASE_URL is required", file=sys.stderr)
        return 2

    try:
        if args.command == "status":
            result = _status(args.queue)
        elif args.command == "jobs":
            result = _jobs(args.state, args.queue, args.limit)
        else:
            result = _show(args.job_id)
            if result is None:
                print("error: job not found", file=sys.stderr)
                return 1
    except (SQLAlchemyError, RuntimeError) as exc:
        # Keep connection details and credentials out of terminal output.
        message = "database unavailable" if isinstance(exc, SQLAlchemyError) else str(exc)
        print(f"error: {message}", file=sys.stderr)
        return 2

    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
