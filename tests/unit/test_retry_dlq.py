"""Tests for retries, exponential backoff, and the DLQ."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from queuectl.cli import main
from queuectl.database import (
    database_session,
    utc_now,
)
from queuectl.repository import (
    mark_worker_stopped,
    register_worker,
)
from queuectl.worker import (
    process_one_available_job,
)


def test_failed_job_retries_then_enters_dlq(
    isolated_database: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A job becomes dead after exhausting failed attempts."""
    assert isolated_database.name == ("queuectl-test.db")

    assert (
        main(
            [
                "config",
                "set",
                "max-retries",
                "2",
            ]
        )
        == 0
    )
    assert (
        main(
            [
                "config",
                "set",
                "backoff-base",
                "1",
            ]
        )
        == 0
    )

    capsys.readouterr()

    assert (
        main(
            [
                "enqueue",
                ('{"id":"retry-job","command":"exit 7"}'),
            ]
        )
        == 0
    )

    capsys.readouterr()

    worker_id = "retry-test-worker"

    with database_session() as connection:
        register_worker(
            connection,
            worker_id,
            os.getpid(),
        )

    assert process_one_available_job(worker_id)

    with database_session() as connection:
        first_result = connection.execute(
            """
            SELECT
                state,
                attempts,
                lifetime_attempts,
                next_run_at,
                exit_code
            FROM jobs
            WHERE id = 'retry-job'
            """
        ).fetchone()

    assert first_result is not None
    assert first_result["state"] == "failed"
    assert first_result["attempts"] == 1
    assert first_result["lifetime_attempts"] == 1
    assert first_result["next_run_at"] is not None
    assert first_result["exit_code"] == 7

    # Make the scheduled retry immediately eligible
    # without making the test sleep.
    with database_session() as connection:
        with connection:
            connection.execute(
                """
                UPDATE jobs
                SET next_run_at = ?
                WHERE id = 'retry-job'
                """,
                (utc_now(),),
            )

    assert process_one_available_job(worker_id)

    with database_session() as connection:
        final_result = connection.execute(
            """
            SELECT
                state,
                attempts,
                lifetime_attempts,
                next_run_at,
                exit_code
            FROM jobs
            WHERE id = 'retry-job'
            """
        ).fetchone()

        events = connection.execute(
            """
            SELECT event_type
            FROM job_events
            WHERE job_id = 'retry-job'
            ORDER BY event_id
            """
        ).fetchall()

        mark_worker_stopped(
            connection,
            worker_id,
        )

    assert final_result is not None
    assert final_result["state"] == "dead"
    assert final_result["attempts"] == 2
    assert final_result["lifetime_attempts"] == 2
    assert final_result["next_run_at"] is None
    assert final_result["exit_code"] == 7

    event_types = [str(event["event_type"]) for event in events]

    assert "retry_scheduled" in event_types
    assert "dead" in event_types


def test_dlq_retry_resets_cycle_but_preserves_history(
    isolated_database: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """DLQ retry resets attempts but retains lifetime attempts."""
    assert (
        main(
            [
                "config",
                "set",
                "max-retries",
                "1",
            ]
        )
        == 0
    )

    capsys.readouterr()

    assert (
        main(
            [
                "enqueue",
                ('{"id":"dlq-job","command":"false"}'),
            ]
        )
        == 0
    )

    capsys.readouterr()

    worker_id = "dlq-test-worker"

    with database_session() as connection:
        register_worker(
            connection,
            worker_id,
            os.getpid(),
        )

    assert process_one_available_job(worker_id)

    assert (
        main(
            [
                "dlq",
                "retry",
                "dlq-job",
            ]
        )
        == 0
    )

    capsys.readouterr()

    with database_session() as connection:
        result = connection.execute(
            """
            SELECT
                state,
                attempts,
                lifetime_attempts,
                next_run_at
            FROM jobs
            WHERE id = 'dlq-job'
            """
        ).fetchone()

        mark_worker_stopped(
            connection,
            worker_id,
        )

    assert result is not None
    assert result["state"] == "pending"
    assert result["attempts"] == 0
    assert result["lifetime_attempts"] == 1
    assert result["next_run_at"] is not None


def test_config_is_snapshotted_when_job_is_enqueued(
    isolated_database: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Later config changes do not mutate existing jobs."""
    assert (
        main(
            [
                "config",
                "set",
                "backoff-base",
                "3",
            ]
        )
        == 0
    )

    capsys.readouterr()

    assert (
        main(
            [
                "enqueue",
                ('{"id":"snapshot-job","command":"true"}'),
            ]
        )
        == 0
    )

    capsys.readouterr()

    assert (
        main(
            [
                "config",
                "set",
                "backoff-base",
                "5",
            ]
        )
        == 0
    )

    capsys.readouterr()

    with database_session() as connection:
        result = connection.execute(
            """
            SELECT backoff_base
            FROM jobs
            WHERE id = 'snapshot-job'
            """
        ).fetchone()

    assert result is not None
    assert result["backoff_base"] == 3
