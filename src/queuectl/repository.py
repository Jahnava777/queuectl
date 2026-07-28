"""Database operations for QueueCTL."""

from __future__ import annotations

import sqlite3

from queuectl.database import utc_now
from queuectl.exceptions import ConflictError, NotFoundError
from queuectl.models import JobView, NewJob, job_row_to_view

JOB_STATES = (
    "pending",
    "processing",
    "completed",
    "failed",
    "dead",
)


def enqueue_job(
    connection: sqlite3.Connection,
    job: NewJob,
) -> None:
    """Persist a new pending job and its first event."""
    now = utc_now()

    try:
        with connection:
            connection.execute(
                """
                INSERT INTO jobs (
                    id,
                    command,
                    state,
                    attempts,
                    lifetime_attempts,
                    max_retries,
                    next_run_at,
                    created_at,
                    updated_at
                )
                VALUES (
                    ?,
                    ?,
                    'pending',
                    0,
                    0,
                    ?,
                    ?,
                    ?,
                    ?
                )
                """,
                (
                    job.job_id,
                    job.command,
                    job.max_retries,
                    now,
                    now,
                    now,
                ),
            )

            connection.execute(
                """
                INSERT INTO job_events (
                    job_id,
                    event_type,
                    details_json,
                    created_at
                )
                VALUES (
                    ?,
                    'enqueued',
                    NULL,
                    ?
                )
                """,
                (
                    job.job_id,
                    now,
                ),
            )

    except sqlite3.IntegrityError as exc:
        raise ConflictError(f"job '{job.job_id}' already exists") from exc


def list_jobs(
    connection: sqlite3.Connection,
    state: str | None = None,
) -> list[JobView]:
    """Return jobs in deterministic creation order."""
    if state is None:
        rows = connection.execute(
            """
            SELECT *
            FROM jobs
            ORDER BY created_at ASC, id ASC
            """
        ).fetchall()
    else:
        rows = connection.execute(
            """
            SELECT *
            FROM jobs
            WHERE state = ?
            ORDER BY created_at ASC, id ASC
            """,
            (state,),
        ).fetchall()

    return [job_row_to_view(row) for row in rows]


def get_config_int(
    connection: sqlite3.Connection,
    key: str,
) -> int:
    """Read a persisted integer configuration value."""
    row = connection.execute(
        """
        SELECT value
        FROM config
        WHERE key = ?
        """,
        (key,),
    ).fetchone()

    if row is None:
        raise RuntimeError(f"missing required configuration key: {key}")

    return int(row["value"])


def set_config_int(
    connection: sqlite3.Connection,
    key: str,
    value: int,
) -> None:
    """Persist an integer configuration value."""
    with connection:
        connection.execute(
            """
            INSERT INTO config (
                key,
                value,
                updated_at
            )
            VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET
                value = excluded.value,
                updated_at = excluded.updated_at
            """,
            (
                key,
                str(value),
                utc_now(),
            ),
        )


def get_state_counts(
    connection: sqlite3.Connection,
) -> dict[str, int]:
    """Return the count for every job state."""
    counts = {state: 0 for state in JOB_STATES}

    rows = connection.execute(
        """
        SELECT state, COUNT(*) AS total
        FROM jobs
        GROUP BY state
        """
    ).fetchall()

    for row in rows:
        counts[str(row["state"])] = int(row["total"])

    return counts


def get_active_worker_count(
    connection: sqlite3.Connection,
) -> int:
    """Return the number of workers not yet stopped."""
    row = connection.execute(
        """
        SELECT COUNT(*) AS total
        FROM workers
        WHERE status IN ('running', 'stopping')
        """
    ).fetchone()

    if row is None:
        return 0

    return int(row["total"])


def retry_dead_job(
    connection: sqlite3.Connection,
    job_id: str,
) -> None:
    """Reset a dead job's current retry cycle."""
    now = utc_now()

    with connection:
        cursor = connection.execute(
            """
            UPDATE jobs
            SET state = 'pending',
                attempts = 0,
                next_run_at = ?,
                claimed_by = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                process_pid = NULL,
                process_group_id = NULL,
                exit_code = NULL,
                started_at = NULL,
                completed_at = NULL,
                updated_at = ?
            WHERE id = ?
              AND state = 'dead'
            """,
            (
                now,
                now,
                job_id,
            ),
        )

        if cursor.rowcount != 1:
            raise NotFoundError(f"dead job '{job_id}' was not found")

        connection.execute(
            """
            INSERT INTO job_events (
                job_id,
                event_type,
                details_json,
                created_at
            )
            VALUES (
                ?,
                'dlq_retried',
                NULL,
                ?
            )
            """,
            (
                job_id,
                now,
            ),
        )
