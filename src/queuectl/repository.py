"""Database operations for QueueCTL."""

from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime, timedelta
from typing import cast
from uuid import uuid4

from queuectl.database import utc_now
from queuectl.exceptions import ConflictError, NotFoundError
from queuectl.models import (
    ClaimedJob,
    JobView,
    NewJob,
    RecoveryClaim,
    job_row_to_view,
)

JOB_STATES = (
    "pending",
    "processing",
    "completed",
    "failed",
    "dead",
)


def timestamp_after(seconds: float) -> str:
    """Return a UTC timestamp after at least the requested delay."""
    value = datetime.now(UTC) + timedelta(seconds=seconds)

    # Round upward rather than truncating fractional seconds. This ensures
    # that a two-second retry delay is never accidentally shorter than two
    # seconds merely because timestamps are stored at whole-second precision.
    if value.microsecond:
        value = (value + timedelta(seconds=1)).replace(microsecond=0)

    return value.isoformat(timespec="seconds").replace("+00:00", "Z")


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
                    backoff_base,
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
                    ?,
                    ?
                )
                """,
                (
                    job.job_id,
                    job.command,
                    job.max_retries,
                    job.backoff_base,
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
                VALUES (?, 'enqueued', NULL, ?)
                """,
                (job.job_id, now),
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
            (key, str(value), utc_now()),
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


def register_worker(
    connection: sqlite3.Connection,
    worker_id: str,
    pid: int,
) -> None:
    """Register a live worker process."""
    now = utc_now()

    with connection:
        connection.execute(
            """
            INSERT INTO workers (
                worker_id,
                pid,
                status,
                stop_requested,
                started_at,
                heartbeat_at,
                stopped_at
            )
            VALUES (?, ?, 'running', 0, ?, ?, NULL)
            """,
            (worker_id, pid, now, now),
        )


def touch_worker(
    connection: sqlite3.Connection,
    worker_id: str,
) -> None:
    """Refresh a worker heartbeat."""
    with connection:
        connection.execute(
            """
            UPDATE workers
            SET heartbeat_at = ?
            WHERE worker_id = ?
              AND status IN ('running', 'stopping')
            """,
            (utc_now(), worker_id),
        )


def worker_stop_requested(
    connection: sqlite3.Connection,
    worker_id: str,
) -> bool:
    """Return whether a worker has been asked to stop."""
    row = connection.execute(
        """
        SELECT stop_requested
        FROM workers
        WHERE worker_id = ?
        """,
        (worker_id,),
    ).fetchone()

    if row is None:
        return True

    return bool(int(row["stop_requested"]))


def request_all_workers_stop(
    connection: sqlite3.Connection,
) -> int:
    """Request graceful shutdown of all active workers."""
    with connection:
        cursor = connection.execute(
            """
            UPDATE workers
            SET stop_requested = 1,
                status = 'stopping',
                heartbeat_at = ?
            WHERE status IN ('running', 'stopping')
              AND stop_requested = 0
            """,
            (utc_now(),),
        )

    return cursor.rowcount


def mark_worker_stopped(
    connection: sqlite3.Connection,
    worker_id: str,
) -> None:
    """Mark a worker as stopped."""
    now = utc_now()

    with connection:
        connection.execute(
            """
            UPDATE workers
            SET status = 'stopped',
                stop_requested = 1,
                heartbeat_at = ?,
                stopped_at = ?
            WHERE worker_id = ?
            """,
            (now, now, worker_id),
        )


def mark_stale_workers_stopped(
    connection: sqlite3.Connection,
    stale_after_seconds: float,
) -> int:
    """Mark workers with expired heartbeats as stopped."""
    now = utc_now()
    cutoff = (
        (datetime.now(UTC) - timedelta(seconds=stale_after_seconds))
        .isoformat(timespec="seconds")
        .replace("+00:00", "Z")
    )

    with connection:
        cursor = connection.execute(
            """
            UPDATE workers
            SET status = 'stopped',
                stop_requested = 1,
                heartbeat_at = ?,
                stopped_at = COALESCE(
                    stopped_at,
                    ?
                )
            WHERE status IN (
                'running',
                'stopping'
            )
              AND heartbeat_at <= ?
            """,
            (
                now,
                now,
                cutoff,
            ),
        )

    return cursor.rowcount


def claim_stale_job_for_recovery(
    connection: sqlite3.Connection,
    recovery_worker_id: str,
    recovery_lease_seconds: float,
) -> RecoveryClaim | None:
    """Atomically acquire one expired processing job for recovery."""
    now = utc_now()
    recovery_lease_token = uuid4().hex
    recovery_lease_expires_at = timestamp_after(recovery_lease_seconds)
    recovery_owner = f"recovery:{recovery_worker_id}"

    connection.execute("BEGIN IMMEDIATE")

    try:
        row = connection.execute(
            """
            SELECT
                id,
                claimed_by,
                lease_token,
                process_group_id
            FROM jobs
            WHERE state = 'processing'
              AND lease_expires_at IS NOT NULL
              AND lease_expires_at <= ?
            ORDER BY
                lease_expires_at ASC,
                created_at ASC,
                id ASC
            LIMIT 1
            """,
            (now,),
        ).fetchone()

        if row is None:
            connection.commit()
            return None

        job_id = cast(str, row["id"])
        original_worker_id = cast(
            str | None,
            row["claimed_by"],
        )
        original_lease_token = cast(
            str | None,
            row["lease_token"],
        )
        process_group_id = cast(
            int | None,
            row["process_group_id"],
        )

        cursor = connection.execute(
            """
            UPDATE jobs
            SET claimed_by = ?,
                lease_token = ?,
                lease_expires_at = ?,
                updated_at = ?
            WHERE id = ?
              AND state = 'processing'
              AND lease_token IS ?
              AND lease_expires_at IS NOT NULL
              AND lease_expires_at <= ?
            """,
            (
                recovery_owner,
                recovery_lease_token,
                recovery_lease_expires_at,
                now,
                job_id,
                original_lease_token,
                now,
            ),
        )

        if cursor.rowcount != 1:
            connection.rollback()
            return None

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
                'recovery_claimed',
                ?,
                ?
            )
            """,
            (
                job_id,
                json.dumps(
                    {
                        "recovery_worker_id": recovery_worker_id,
                        "original_worker_id": original_worker_id,
                        "process_group_id": process_group_id,
                    },
                    separators=(",", ":"),
                ),
                now,
            ),
        )

        connection.commit()

    except BaseException:
        connection.rollback()
        raise

    return RecoveryClaim(
        job_id=job_id,
        original_worker_id=original_worker_id,
        original_lease_token=(original_lease_token),
        recovery_lease_token=(recovery_lease_token),
        process_group_id=process_group_id,
    )


def finish_stale_job_recovery(
    connection: sqlite3.Connection,
    recovery: RecoveryClaim,
    termination_result: str,
) -> bool:
    """Return an exclusively recovered job to pending."""
    now = utc_now()

    with connection:
        cursor = connection.execute(
            """
            UPDATE jobs
            SET state = 'pending',
                next_run_at = ?,
                claimed_by = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                process_pid = NULL,
                process_group_id = NULL,
                started_at = NULL,
                updated_at = ?
            WHERE id = ?
              AND state = 'processing'
              AND lease_token = ?
            """,
            (
                now,
                now,
                recovery.job_id,
                recovery.recovery_lease_token,
            ),
        )

        if cursor.rowcount != 1:
            return False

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
                'recovered',
                ?,
                ?
            )
            """,
            (
                recovery.job_id,
                json.dumps(
                    {
                        "original_worker_id": recovery.original_worker_id,
                        "termination_result": termination_result,
                    },
                    separators=(",", ":"),
                ),
                now,
            ),
        )

        if recovery.original_worker_id is not None:
            connection.execute(
                """
                UPDATE workers
                SET status = 'stopped',
                    stop_requested = 1,
                    heartbeat_at = ?,
                    stopped_at = COALESCE(
                        stopped_at,
                        ?
                    )
                WHERE worker_id = ?
                """,
                (
                    now,
                    now,
                    recovery.original_worker_id,
                ),
            )

    return True


def claim_next_job(
    connection: sqlite3.Connection,
    worker_id: str,
    lease_seconds: float,
) -> ClaimedJob | None:
    """Atomically claim the oldest eligible job."""
    now = utc_now()
    lease_token = uuid4().hex
    lease_expires_at = timestamp_after(lease_seconds)

    with connection:
        row = connection.execute(
            """
            UPDATE jobs
            SET state = 'processing',
                claimed_by = ?,
                lease_token = ?,
                lease_expires_at = ?,
                next_run_at = NULL,
                started_at = ?,
                updated_at = ?
            WHERE id = (
                SELECT id
                FROM jobs
                WHERE state IN (
                    'pending',
                    'failed'
                )
                  AND (
                      next_run_at IS NULL
                      OR next_run_at <= ?
                  )
                  AND EXISTS (
                      SELECT 1
                      FROM workers
                      WHERE worker_id = ?
                        AND status = 'running'
                        AND stop_requested = 0
                  )
                ORDER BY created_at ASC, id ASC
                LIMIT 1
            )
              AND state IN (
                  'pending',
                  'failed'
              )
            RETURNING id, command, lease_token
            """,
            (
                worker_id,
                lease_token,
                lease_expires_at,
                now,
                now,
                now,
                worker_id,
            ),
        ).fetchone()

        if row is None:
            return None

        job_id = cast(str, row["id"])

        connection.execute(
            """
            INSERT INTO job_events (
                job_id,
                event_type,
                details_json,
                created_at
            )
            VALUES (?, 'claimed', ?, ?)
            """,
            (
                job_id,
                json.dumps(
                    {"worker_id": worker_id},
                    separators=(",", ":"),
                ),
                now,
            ),
        )

    return ClaimedJob(
        job_id=job_id,
        command=cast(str, row["command"]),
        lease_token=cast(
            str,
            row["lease_token"],
        ),
    )


def set_job_process_metadata(
    connection: sqlite3.Connection,
    job: ClaimedJob,
    process_pid: int,
    process_group_id: int,
) -> bool:
    """Persist the process executing a claimed job."""
    with connection:
        cursor = connection.execute(
            """
            UPDATE jobs
            SET process_pid = ?,
                process_group_id = ?,
                updated_at = ?
            WHERE id = ?
              AND state = 'processing'
              AND lease_token = ?
            """,
            (
                process_pid,
                process_group_id,
                utc_now(),
                job.job_id,
                job.lease_token,
            ),
        )

    return cursor.rowcount == 1


def renew_job_lease(
    connection: sqlite3.Connection,
    worker_id: str,
    job: ClaimedJob,
    lease_seconds: float,
) -> bool:
    """Renew a worker heartbeat and its active job lease."""
    now = utc_now()
    lease_expires_at = timestamp_after(lease_seconds)

    with connection:
        connection.execute(
            """
            UPDATE workers
            SET heartbeat_at = ?
            WHERE worker_id = ?
              AND status IN ('running', 'stopping')
            """,
            (now, worker_id),
        )

        cursor = connection.execute(
            """
            UPDATE jobs
            SET lease_expires_at = ?,
                updated_at = ?
            WHERE id = ?
              AND state = 'processing'
              AND claimed_by = ?
              AND lease_token = ?
            """,
            (
                lease_expires_at,
                now,
                job.job_id,
                worker_id,
                job.lease_token,
            ),
        )

    return cursor.rowcount == 1


def complete_job(
    connection: sqlite3.Connection,
    job: ClaimedJob,
    exit_code: int,
    stdout_text: str,
    stderr_text: str,
) -> bool:
    """Complete a job owned by the supplied lease token."""
    now = utc_now()

    with connection:
        cursor = connection.execute(
            """
            UPDATE jobs
            SET state = 'completed',
                attempts = attempts + 1,
                lifetime_attempts = lifetime_attempts + 1,
                exit_code = ?,
                stdout_text = ?,
                stderr_text = ?,
                completed_at = ?,
                updated_at = ?,
                claimed_by = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                process_pid = NULL,
                process_group_id = NULL
            WHERE id = ?
              AND state = 'processing'
              AND lease_token = ?
            """,
            (
                exit_code,
                stdout_text,
                stderr_text,
                now,
                now,
                job.job_id,
                job.lease_token,
            ),
        )

        if cursor.rowcount == 1:
            connection.execute(
                """
                INSERT INTO job_events (
                    job_id,
                    event_type,
                    details_json,
                    created_at
                )
                VALUES (?, 'completed', ?, ?)
                """,
                (
                    job.job_id,
                    json.dumps(
                        {"exit_code": exit_code},
                        separators=(",", ":"),
                    ),
                    now,
                ),
            )

    return cursor.rowcount == 1


def fail_job(
    connection: sqlite3.Connection,
    job: ClaimedJob,
    exit_code: int,
    stdout_text: str,
    stderr_text: str,
) -> bool:
    """Schedule a retry or move an exhausted job to the DLQ."""
    now = utc_now()

    with connection:
        row = connection.execute(
            """
            SELECT
                attempts,
                max_retries,
                backoff_base
            FROM jobs
            WHERE id = ?
              AND state = 'processing'
              AND lease_token = ?
            """,
            (
                job.job_id,
                job.lease_token,
            ),
        ).fetchone()

        if row is None:
            return False

        completed_attempts = int(row["attempts"]) + 1
        max_retries = int(row["max_retries"])
        backoff_base = int(row["backoff_base"])

        if completed_attempts >= max_retries:
            next_state = "dead"
            next_run_at = None
            event_type = "dead"
            delay_seconds: int | None = None
        else:
            next_state = "failed"
            delay_seconds = backoff_base**completed_attempts
            next_run_at = timestamp_after(float(delay_seconds))
            event_type = "retry_scheduled"

        cursor = connection.execute(
            """
            UPDATE jobs
            SET state = ?,
                attempts = ?,
                lifetime_attempts =
                    lifetime_attempts + 1,
                exit_code = ?,
                stdout_text = ?,
                stderr_text = ?,
                next_run_at = ?,
                updated_at = ?,
                claimed_by = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                process_pid = NULL,
                process_group_id = NULL
            WHERE id = ?
              AND state = 'processing'
              AND lease_token = ?
            """,
            (
                next_state,
                completed_attempts,
                exit_code,
                stdout_text,
                stderr_text,
                next_run_at,
                now,
                job.job_id,
                job.lease_token,
            ),
        )

        if cursor.rowcount != 1:
            return False

        event_details: dict[str, object] = {
            "exit_code": exit_code,
            "attempts": completed_attempts,
        }

        if delay_seconds is not None:
            event_details.update(
                {
                    "delay_seconds": delay_seconds,
                    "next_run_at": next_run_at,
                }
            )

        connection.execute(
            """
            INSERT INTO job_events (
                job_id,
                event_type,
                details_json,
                created_at
            )
            VALUES (?, ?, ?, ?)
            """,
            (
                job.job_id,
                event_type,
                json.dumps(
                    event_details,
                    separators=(",", ":"),
                ),
                now,
            ),
        )

    return True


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
            (now, now, job_id),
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
            VALUES (?, 'dlq_retried', NULL, ?)
            """,
            (job_id, now),
        )
