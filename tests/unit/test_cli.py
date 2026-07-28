"""Tests for QueueCTL command handling."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from queuectl.cli import build_parser, main


def test_enqueue_command_is_parsed() -> None:
    parser = build_parser()

    args = parser.parse_args(
        [
            "enqueue",
            '{"id":"job1","command":"echo hello"}',
        ]
    )

    assert args.command == "enqueue"


def test_enqueue_and_list_json(
    isolated_database: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert isolated_database.name == ("queuectl-test.db")

    result = main(
        [
            "enqueue",
            '{"id":"job1","command":"echo hello"}',
        ]
    )

    assert result == 0
    assert "Enqueued job job1" in (capsys.readouterr().out)

    result = main(
        [
            "list",
            "--state",
            "pending",
            "--json",
        ]
    )

    assert result == 0

    captured = capsys.readouterr()
    jobs = json.loads(captured.out)

    assert len(jobs) == 1
    assert jobs[0]["id"] == "job1"
    assert jobs[0]["state"] == "pending"
    assert jobs[0]["attempts"] == 0
    assert jobs[0]["max_retries"] == 3


def test_duplicate_job_is_rejected(
    isolated_database: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert not isolated_database.exists()

    job = '{"id":"job1","command":"echo hello"}'

    assert main(["enqueue", job]) == 0
    capsys.readouterr()

    assert main(["enqueue", job]) == 1

    captured = capsys.readouterr()

    assert captured.out == ""
    assert "already exists" in captured.err


def test_config_applies_to_new_jobs(
    isolated_database: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert isolated_database.parent.exists()

    assert (
        main(
            [
                "config",
                "set",
                "max-retries",
                "5",
            ]
        )
        == 0
    )

    capsys.readouterr()

    assert (
        main(
            [
                "enqueue",
                '{"id":"job2","command":"true"}',
            ]
        )
        == 0
    )

    capsys.readouterr()

    assert (
        main(
            [
                "list",
                "--state",
                "pending",
                "--json",
            ]
        )
        == 0
    )

    jobs = json.loads(capsys.readouterr().out)

    assert jobs[0]["max_retries"] == 5
