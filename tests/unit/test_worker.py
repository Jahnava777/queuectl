"""Tests for worker claiming and execution."""

from __future__ import annotations

import os
from pathlib import Path

from queuectl.cli import main
from queuectl.database import database_session
from queuectl.repository import (
    claim_next_job,
    list_jobs,
    mark_worker_stopped,
    register_worker,
)
from queuectl.worker import (
    JOB_LEASE_SECONDS,
    process_one_available_job,
)


def test_worker_completes_successful_job(
    isolated_database: Path,
) -> None:
    assert isolated_database.name == ("queuectl-test.db")

    assert (
        main(
            [
                "enqueue",
                ('{"id":"worker-job","command":"echo worker-ok"}'),
            ]
        )
        == 0
    )

    worker_id = "test-worker"

    with database_session() as connection:
        register_worker(
            connection,
            worker_id,
            os.getpid(),
        )

    assert process_one_available_job(worker_id)

    with database_session() as connection:
        completed = list_jobs(
            connection,
            "completed",
        )

        raw_job = connection.execute(
            """
            SELECT stdout_text, exit_code
            FROM jobs
            WHERE id = 'worker-job'
            """
        ).fetchone()

        mark_worker_stopped(
            connection,
            worker_id,
        )

    assert len(completed) == 1
    assert completed[0]["id"] == "worker-job"
    assert completed[0]["attempts"] == 1

    assert raw_job is not None
    assert raw_job["stdout_text"] == "worker-ok\n"
    assert raw_job["exit_code"] == 0


def test_second_worker_cannot_claim_same_job(
    isolated_database: Path,
) -> None:
    assert not isolated_database.exists()

    assert (
        main(
            [
                "enqueue",
                '{"id":"atomic-job","command":"sleep 1"}',
            ]
        )
        == 0
    )

    with database_session() as connection:
        register_worker(
            connection,
            "worker-one",
            1001,
        )
        register_worker(
            connection,
            "worker-two",
            1002,
        )

        first_claim = claim_next_job(
            connection,
            "worker-one",
            JOB_LEASE_SECONDS,
        )

        second_claim = claim_next_job(
            connection,
            "worker-two",
            JOB_LEASE_SECONDS,
        )

    assert first_claim is not None
    assert first_claim.job_id == "atomic-job"
    assert second_claim is None
