"""Tests for expired-lease crash recovery."""

from __future__ import annotations

import os
from pathlib import Path

from queuectl.cli import main
from queuectl.database import database_session
from queuectl.repository import (
    claim_next_job,
    mark_worker_stopped,
    register_worker,
)
from queuectl.worker import (
    JOB_LEASE_SECONDS,
    process_one_available_job,
    recover_one_stale_job,
)


def test_expired_processing_job_is_recovered(
    isolated_database: Path,
) -> None:
    """An expired processing lease returns to pending."""
    assert isolated_database.name == ("queuectl-test.db")

    assert (
        main(
            [
                "enqueue",
                ('{"id":"crash-job","command":"echo recovered"}'),
            ]
        )
        == 0
    )

    crashed_worker = "crashed-worker"
    recovery_worker = "recovery-worker"

    with database_session() as connection:
        register_worker(
            connection,
            crashed_worker,
            1001,
        )
        register_worker(
            connection,
            recovery_worker,
            os.getpid(),
        )

        claimed = claim_next_job(
            connection,
            crashed_worker,
            JOB_LEASE_SECONDS,
        )

        assert claimed is not None

        with connection:
            connection.execute(
                """
                UPDATE jobs
                SET lease_expires_at =
                    '2000-01-01T00:00:00Z',
                    process_pid = NULL,
                    process_group_id = NULL
                WHERE id = 'crash-job'
                """
            )

    assert recover_one_stale_job(recovery_worker)

    with database_session() as connection:
        recovered = connection.execute(
            """
            SELECT
                state,
                attempts,
                lifetime_attempts,
                claimed_by,
                lease_token,
                process_group_id
            FROM jobs
            WHERE id = 'crash-job'
            """
        ).fetchone()

        crashed_worker_row = connection.execute(
            """
                SELECT
                    status,
                    stop_requested
                FROM workers
                WHERE worker_id = ?
                """,
            (crashed_worker,),
        ).fetchone()

        events = connection.execute(
            """
            SELECT event_type
            FROM job_events
            WHERE job_id = 'crash-job'
            ORDER BY event_id
            """
        ).fetchall()

    assert recovered is not None
    assert recovered["state"] == "pending"
    assert recovered["attempts"] == 0
    assert recovered["lifetime_attempts"] == 0
    assert recovered["claimed_by"] is None
    assert recovered["lease_token"] is None
    assert recovered["process_group_id"] is None

    assert crashed_worker_row is not None
    assert crashed_worker_row["status"] == "stopped"
    assert crashed_worker_row["stop_requested"] == 1

    event_types = [str(event["event_type"]) for event in events]

    assert "recovery_claimed" in event_types
    assert "recovered" in event_types

    assert process_one_available_job(recovery_worker)

    with database_session() as connection:
        completed = connection.execute(
            """
            SELECT
                state,
                attempts,
                stdout_text
            FROM jobs
            WHERE id = 'crash-job'
            """
        ).fetchone()

        mark_worker_stopped(
            connection,
            recovery_worker,
        )

    assert completed is not None
    assert completed["state"] == "completed"
    assert completed["attempts"] == 1
    assert completed["stdout_text"] == "recovered\n"


def test_active_processing_lease_is_not_recovered(
    isolated_database: Path,
) -> None:
    """A non-expired lease remains owned by its worker."""
    assert (
        main(
            [
                "enqueue",
                ('{"id":"active-job","command":"sleep 1"}'),
            ]
        )
        == 0
    )

    active_worker = "active-worker"
    recovery_worker = "second-worker"

    with database_session() as connection:
        register_worker(
            connection,
            active_worker,
            1001,
        )
        register_worker(
            connection,
            recovery_worker,
            os.getpid(),
        )

        claimed = claim_next_job(
            connection,
            active_worker,
            JOB_LEASE_SECONDS,
        )

    assert claimed is not None

    assert not recover_one_stale_job(recovery_worker)

    with database_session() as connection:
        job = connection.execute(
            """
            SELECT
                state,
                claimed_by,
                lease_token
            FROM jobs
            WHERE id = 'active-job'
            """
        ).fetchone()

    assert job is not None
    assert job["state"] == "processing"
    assert job["claimed_by"] == active_worker
    assert job["lease_token"] == (claimed.lease_token)
