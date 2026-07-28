"""SQLite connection and schema management for QueueCTL."""

from __future__ import annotations

import os
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

DEFAULT_DB_PATH = Path.home() / ".queuectl" / "queuectl.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    command TEXT NOT NULL,
    state TEXT NOT NULL CHECK (
        state IN ('pending', 'processing', 'completed', 'failed', 'dead')
    ),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    lifetime_attempts INTEGER NOT NULL DEFAULT 0 CHECK (lifetime_attempts >= 0),
    max_retries INTEGER NOT NULL CHECK (max_retries >= 1),
    next_run_at TEXT,
    claimed_by TEXT,
    lease_token TEXT,
    lease_expires_at TEXT,
    process_pid INTEGER,
    process_group_id INTEGER,
    exit_code INTEGER,
    stdout_text TEXT,
    stderr_text TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    started_at TEXT,
    completed_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_jobs_claimable
ON jobs (state, next_run_at, created_at);

CREATE INDEX IF NOT EXISTS idx_jobs_lease
ON jobs (state, lease_expires_at);

CREATE TABLE IF NOT EXISTS workers (
    worker_id TEXT PRIMARY KEY,
    pid INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN ('running', 'stopping', 'stopped')
    ),
    stop_requested INTEGER NOT NULL DEFAULT 0 CHECK (
        stop_requested IN (0, 1)
    ),
    started_at TEXT NOT NULL,
    heartbeat_at TEXT NOT NULL,
    stopped_at TEXT
);

CREATE TABLE IF NOT EXISTS config (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS job_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    details_json TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at TEXT NOT NULL
);
"""


def utc_now() -> str:
    """Return the current UTC time as ISO-8601 with a trailing Z."""
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def get_database_path() -> Path:
    """Resolve the database location."""
    configured_path = os.environ.get("QUEUECTL_DB")

    if configured_path:
        return Path(configured_path).expanduser()

    return DEFAULT_DB_PATH


def connect(
    database_path: Path | None = None,
) -> sqlite3.Connection:
    """Open a configured SQLite connection."""
    path = database_path or get_database_path()
    path.parent.mkdir(parents=True, exist_ok=True)

    connection = sqlite3.connect(
        path,
        timeout=5.0,
    )

    connection.row_factory = sqlite3.Row

    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA busy_timeout = 5000")
    connection.execute("PRAGMA journal_mode = WAL")

    return connection


def initialize_database(
    connection: sqlite3.Connection,
) -> None:
    """Create the schema and persisted default configuration."""
    now = utc_now()

    with connection:
        connection.executescript(SCHEMA)

        connection.executemany(
            """
            INSERT OR IGNORE INTO config (
                key,
                value,
                updated_at
            )
            VALUES (?, ?, ?)
            """,
            (
                ("max-retries", "3", now),
                ("backoff-base", "2", now),
            ),
        )


@contextmanager
def database_session(
    database_path: Path | None = None,
) -> Iterator[sqlite3.Connection]:
    """Yield an initialized connection and always close it."""
    connection = connect(database_path)

    try:
        initialize_database(connection)
        yield connection
    finally:
        connection.close()
