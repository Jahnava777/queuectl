"""Command-line interface for QueueCTL."""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from queuectl import __version__

JOB_STATES = ("pending", "processing", "completed", "failed", "dead")


def build_parser() -> argparse.ArgumentParser:
    """Construct and return the QueueCTL command-line parser."""
    parser = argparse.ArgumentParser(
        prog="queuectl",
        description="Persistent and crash-resilient background job queue.",
    )

    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )

    subparsers = parser.add_subparsers(dest="command")

    enqueue_parser = subparsers.add_parser(
        "enqueue",
        help="Add a background job to the queue.",
    )
    enqueue_parser.add_argument(
        "job",
        help="Job specification as a JSON object.",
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
        help="Print only a JSON array to stdout.",
    )

    subparsers.add_parser(
        "status",
        help="Show job-state and worker summary.",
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
        help="Number of worker processes to start.",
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
        help="Identifier of the dead job.",
    )

    config_parser = subparsers.add_parser(
        "config",
        help="Manage persisted QueueCTL configuration.",
    )
    config_subparsers = config_parser.add_subparsers(dest="config_command")

    config_set_parser = config_subparsers.add_parser(
        "set",
        help="Set a configuration value.",
    )
    config_set_parser.add_argument(
        "key",
        choices=("max-retries", "backoff-base"),
        help="Configuration key.",
    )
    config_set_parser.add_argument(
        "value",
        type=int,
        help="Configuration value.",
    )

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the QueueCTL command-line application."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command is None:
        parser.print_help()
        return 0

    # Command implementations will be connected incrementally.
    print(f"Command '{args.command}' is not implemented yet.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
