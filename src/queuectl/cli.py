"""Command-line interface for QueueCTL."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence

from queuectl import __version__
from queuectl.config import validate_config_value
from queuectl.database import database_session
from queuectl.exceptions import QueueCtlError
from queuectl.models import JobView, parse_job
from queuectl.repository import (
    JOB_STATES,
    enqueue_job,
    get_active_worker_count,
    get_config_int,
    get_state_counts,
    list_jobs,
    request_all_workers_stop,
    retry_dead_job,
    set_config_int,
)
from queuectl.worker import start_workers


def build_parser() -> argparse.ArgumentParser:
    """Construct the QueueCTL parser."""
    parser = argparse.ArgumentParser(
        prog="queuectl",
        description=("Persistent and crash-resilient background job queue."),
    )

    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )

    subparsers = parser.add_subparsers(dest="command")

    enqueue_parser = subparsers.add_parser(
        "enqueue",
        help="Add a background job.",
    )
    enqueue_parser.add_argument(
        "job",
        help="Job specification as JSON.",
    )

    list_parser = subparsers.add_parser(
        "list",
        help="List jobs.",
    )
    list_parser.add_argument(
        "--state",
        choices=JOB_STATES,
        help="Filter jobs by state.",
    )
    list_parser.add_argument(
        "--json",
        action="store_true",
        help="Print only a JSON array.",
    )

    subparsers.add_parser(
        "status",
        help="Show job and worker summary.",
    )

    worker_parser = subparsers.add_parser(
        "worker",
        help="Manage worker processes.",
    )
    worker_subparsers = worker_parser.add_subparsers(dest="worker_command")

    worker_start_parser = worker_subparsers.add_parser(
        "start",
        help="Start workers in the foreground.",
    )
    worker_start_parser.add_argument(
        "--count",
        type=int,
        default=1,
        help="Number of worker processes.",
    )

    worker_subparsers.add_parser(
        "stop",
        help="Gracefully stop active workers.",
    )

    dlq_parser = subparsers.add_parser(
        "dlq",
        help="Manage the Dead Letter Queue.",
    )
    dlq_subparsers = dlq_parser.add_subparsers(dest="dlq_command")

    dlq_subparsers.add_parser(
        "list",
        help="List dead jobs.",
    )

    dlq_retry_parser = dlq_subparsers.add_parser(
        "retry",
        help="Re-enqueue a dead job.",
    )
    dlq_retry_parser.add_argument(
        "job_id",
        help="Dead job identifier.",
    )

    config_parser = subparsers.add_parser(
        "config",
        help="Manage persisted configuration.",
    )
    config_subparsers = config_parser.add_subparsers(dest="config_command")

    config_set_parser = config_subparsers.add_parser(
        "set",
        help="Set a configuration value.",
    )
    config_set_parser.add_argument(
        "key",
        choices=(
            "max-retries",
            "backoff-base",
        ),
    )
    config_set_parser.add_argument(
        "value",
        type=int,
    )

    return parser


def print_jobs_table(
    jobs: list[JobView],
) -> None:
    """Print a human-readable jobs table."""
    if not jobs:
        print("No jobs found.")
        return

    print(f"{'ID':<24} {'STATE':<12} {'ATTEMPTS':<10} COMMAND")

    for job in jobs:
        print(f"{job['id']:<24} {job['state']:<12} {job['attempts']:<10} {job['command']}")


def run_command(
    args: argparse.Namespace,
) -> int:
    """Execute a parsed QueueCTL command."""
    if args.command == "worker" and args.worker_command == "start":
        return start_workers(int(args.count))

    with database_session() as connection:
        if args.command == "enqueue":
            default_max_retries = get_config_int(
                connection,
                "max-retries",
            )
            default_backoff_base = get_config_int(
                connection,
                "backoff-base",
            )

            job = parse_job(
                str(args.job),
                default_max_retries,
                default_backoff_base,
            )

            enqueue_job(connection, job)
            print(f"Enqueued job {job.job_id}")
            return 0

        if args.command == "list":
            jobs = list_jobs(
                connection,
                args.state,
            )

            if args.json:
                print(
                    json.dumps(
                        jobs,
                        separators=(",", ":"),
                    )
                )
            else:
                print_jobs_table(jobs)

            return 0

        if args.command == "status":
            counts = get_state_counts(connection)

            print("QueueCTL status")

            for state in JOB_STATES:
                print(f"{state}: {counts[state]}")

            active_workers = get_active_worker_count(connection)

            print(f"active_workers: {active_workers}")
            return 0

        if args.command == "worker" and args.worker_command == "stop":
            stopped = request_all_workers_stop(connection)

            print(f"Stop requested for {stopped} worker(s)")
            return 0

        if args.command == "config" and args.config_command == "set":
            key = str(args.key)
            value = int(args.value)

            validate_config_value(
                key,
                value,
            )

            set_config_int(
                connection,
                key,
                value,
            )

            print(f"Set {key}={value}")
            return 0

        if args.command == "dlq" and args.dlq_command == "list":
            print_jobs_table(
                list_jobs(
                    connection,
                    "dead",
                )
            )
            return 0

        if args.command == "dlq" and args.dlq_command == "retry":
            retry_dead_job(
                connection,
                str(args.job_id),
            )

            print(f"Re-enqueued dead job {args.job_id}")
            return 0

    return 2


def main(
    argv: Sequence[str] | None = None,
) -> int:
    """Run QueueCTL."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command is None:
        parser.print_help()
        return 0

    try:
        return run_command(args)
    except QueueCtlError as exc:
        print(
            f"error: {exc}",
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
