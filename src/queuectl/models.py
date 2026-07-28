"""Input validation and public job representations."""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from typing import TypedDict, cast

from queuectl.exceptions import ValidationError


@dataclass(frozen=True, slots=True)
class NewJob:
    """Validated information needed to enqueue a job."""

    job_id: str
    command: str
    max_retries: int
    backoff_base: int


@dataclass(frozen=True, slots=True)
class ClaimedJob:
    """A job exclusively leased to one worker."""

    job_id: str
    command: str
    lease_token: str


@dataclass(frozen=True, slots=True)
class RecoveryClaim:
    """Exclusive ownership of an expired processing job."""

    job_id: str
    original_worker_id: str | None
    original_lease_token: str | None
    recovery_lease_token: str
    process_group_id: int | None


class JobView(TypedDict):
    """JSON-safe public representation of a job."""

    id: str
    command: str
    state: str
    attempts: int
    max_retries: int
    created_at: str
    updated_at: str
    next_run_at: str | None


def parse_job(
    raw_job: str,
    default_max_retries: int,
    default_backoff_base: int,
) -> NewJob:
    """Parse and validate a JSON job specification."""
    try:
        decoded = json.loads(raw_job)
    except json.JSONDecodeError as exc:
        raise ValidationError(f"job must be valid JSON: {exc.msg}") from exc

    if not isinstance(decoded, dict):
        raise ValidationError("job must be a JSON object")

    payload = cast(dict[str, object], decoded)

    job_id = payload.get("id")
    command = payload.get("command")
    max_retries = payload.get(
        "max_retries",
        default_max_retries,
    )

    if not isinstance(job_id, str) or not job_id.strip():
        raise ValidationError("job field 'id' must be a non-empty string")

    if len(job_id) > 200:
        raise ValidationError("job field 'id' must not exceed 200 characters")

    if not isinstance(command, str) or not command.strip():
        raise ValidationError("job field 'command' must be a non-empty string")

    if isinstance(max_retries, bool) or not isinstance(max_retries, int):
        raise ValidationError("job field 'max_retries' must be an integer")

    if not 1 <= max_retries <= 100:
        raise ValidationError("job field 'max_retries' must be between 1 and 100")

    return NewJob(
        job_id=job_id.strip(),
        command=command,
        max_retries=max_retries,
        backoff_base=default_backoff_base,
    )


def job_row_to_view(
    row: sqlite3.Row,
) -> JobView:
    """Convert a SQLite row into the public representation."""
    return JobView(
        id=cast(str, row["id"]),
        command=cast(str, row["command"]),
        state=cast(str, row["state"]),
        attempts=cast(int, row["attempts"]),
        max_retries=cast(int, row["max_retries"]),
        created_at=cast(str, row["created_at"]),
        updated_at=cast(str, row["updated_at"]),
        next_run_at=cast(
            str | None,
            row["next_run_at"],
        ),
    )
