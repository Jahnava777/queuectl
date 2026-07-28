"""Tests for the QueueCTL argument parser."""

from queuectl.cli import build_parser


def test_enqueue_command_is_parsed() -> None:
    parser = build_parser()

    args = parser.parse_args(
        ["enqueue", '{"id":"job1","command":"echo hello"}']
    )

    assert args.command == "enqueue"
    assert args.job == '{"id":"job1","command":"echo hello"}'


def test_list_json_command_is_parsed() -> None:
    parser = build_parser()

    args = parser.parse_args(
        ["list", "--state", "pending", "--json"]
    )

    assert args.command == "list"
    assert args.state == "pending"
    assert args.json is True


def test_worker_count_is_parsed() -> None:
    parser = build_parser()

    args = parser.parse_args(
        ["worker", "start", "--count", "3"]
    )

    assert args.command == "worker"
    assert args.worker_command == "start"
    assert args.count == 3
