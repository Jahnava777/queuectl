"""Black-box tests for QueueCTL signal and shutdown semantics."""

from __future__ import annotations

import json
import os
import shlex
import shutil
import signal
import subprocess
import time
from pathlib import Path
from typing import cast

import pytest

QUEUECTL_EXECUTABLE = shutil.which("queuectl")

if QUEUECTL_EXECUTABLE is None:
    raise RuntimeError(
        'The queuectl executable is unavailable. Run: python -m pip install -e ".[dev]"'
    )


@pytest.fixture
def cli_environment(
    tmp_path: Path,
) -> dict[str, str]:
    """Create an isolated QueueCTL environment."""
    environment = os.environ.copy()
    environment["QUEUECTL_DB"] = str(tmp_path / "queuectl-signal-test.db")
    environment["PYTHONUNBUFFERED"] = "1"
    return environment


def run_cli(
    environment: dict[str, str],
    *arguments: str,
    check: bool = True,
    timeout: float = 15.0,
) -> subprocess.CompletedProcess[str]:
    """Run the installed QueueCTL executable."""
    result = subprocess.run(
        [
            QUEUECTL_EXECUTABLE,
            *arguments,
        ],
        env=environment,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )

    if check and result.returncode != 0:
        raise AssertionError(
            "QueueCTL command failed.\n"
            f"Command: queuectl {' '.join(arguments)}\n"
            f"Exit code: {result.returncode}\n"
            f"stdout:\n{result.stdout}\n"
            f"stderr:\n{result.stderr}"
        )

    return result


def enqueue_job(
    environment: dict[str, str],
    job_id: str,
    command: str,
) -> None:
    """Enqueue one job through the public CLI."""
    payload = json.dumps(
        {
            "id": job_id,
            "command": command,
        },
        separators=(",", ":"),
    )

    run_cli(
        environment,
        "enqueue",
        payload,
    )


def start_worker(
    environment: dict[str, str],
) -> subprocess.Popen[str]:
    """Start one foreground worker in a separate process session."""
    return subprocess.Popen(
        [
            QUEUECTL_EXECUTABLE,
            "worker",
            "start",
            "--count",
            "1",
        ],
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )


def read_jobs(
    environment: dict[str, str],
    state: str,
) -> list[dict[str, object]]:
    """Read jobs through the required strict JSON interface."""
    result = run_cli(
        environment,
        "list",
        "--state",
        state,
        "--json",
    )

    decoded = json.loads(result.stdout)

    if not isinstance(decoded, list):
        raise TypeError("queuectl list --json did not return a JSON array")

    return cast(
        list[dict[str, object]],
        decoded,
    )


def wait_for_job_state(
    environment: dict[str, str],
    job_id: str,
    state: str,
    timeout: float = 15.0,
) -> dict[str, object]:
    """Wait for one job to reach the requested state."""
    deadline = time.monotonic() + timeout
    last_jobs: list[dict[str, object]] = []

    while time.monotonic() < deadline:
        last_jobs = read_jobs(
            environment,
            state,
        )

        for job in last_jobs:
            if job.get("id") == job_id:
                return job

        time.sleep(0.1)

    raise AssertionError(f"Job {job_id!r} did not reach {state!r}. Last jobs: {last_jobs!r}")


def force_cleanup(worker: subprocess.Popen[str]) -> None:
    """Ensure a worker process cannot survive a failed test."""
    if worker.poll() is not None:
        return

    os.killpg(
        worker.pid,
        signal.SIGKILL,
    )
    worker.wait(timeout=5.0)


@pytest.mark.parametrize(
    "shutdown_signal",
    [
        signal.SIGINT,
        signal.SIGTERM,
    ],
    ids=[
        "sigint",
        "sigterm",
    ],
)
def test_signal_finishes_current_job_before_exit(
    cli_environment: dict[str, str],
    tmp_path: Path,
    shutdown_signal: signal.Signals,
) -> None:
    """SIGINT and SIGTERM finish the in-flight job before exit."""
    started_file = tmp_path / "signal-started.marker"
    completed_file = tmp_path / "signal-completed.txt"

    command = (
        f"touch {shlex.quote(str(started_file))}; "
        "sleep 1.5; "
        f"printf 'completed\\n' > "
        f"{shlex.quote(str(completed_file))}"
    )

    enqueue_job(
        cli_environment,
        "signal-job",
        command,
    )

    worker = start_worker(cli_environment)

    try:
        wait_for_job_state(
            cli_environment,
            "signal-job",
            "processing",
        )

        marker_deadline = time.monotonic() + 5.0

        while not started_file.exists() and time.monotonic() < marker_deadline:
            time.sleep(0.05)

        assert started_file.exists()

        worker.send_signal(shutdown_signal)

        worker.wait(timeout=10.0)

        completed_job = wait_for_job_state(
            cli_environment,
            "signal-job",
            "completed",
            timeout=5.0,
        )
    finally:
        force_cleanup(worker)

    assert worker.returncode == 0
    assert completed_job["attempts"] == 1
    assert completed_file.read_text() == "completed\n"
    assert (
        read_jobs(
            cli_environment,
            "processing",
        )
        == []
    )


def test_worker_stop_finishes_current_job_without_claiming_next(
    cli_environment: dict[str, str],
    tmp_path: Path,
) -> None:
    """A cross-terminal stop request drains only the in-flight job."""
    first_started = tmp_path / "first-started.marker"
    release_file = tmp_path / "release-first-job.marker"
    first_completed = tmp_path / "first-completed.txt"
    second_completed = tmp_path / "second-completed.txt"

    first_command = (
        f"touch {shlex.quote(str(first_started))}; "
        f"while [ ! -f {shlex.quote(str(release_file))} ]; "
        "do sleep 0.1; done; "
        f"printf 'first\n' > "
        f"{shlex.quote(str(first_completed))}"
    )
    second_command = f"printf 'second\\n' > {shlex.quote(str(second_completed))}"

    enqueue_job(
        cli_environment,
        "first-job",
        first_command,
    )
    enqueue_job(
        cli_environment,
        "second-job",
        second_command,
    )

    worker = start_worker(cli_environment)

    try:
        wait_for_job_state(
            cli_environment,
            "first-job",
            "processing",
        )

        marker_deadline = time.monotonic() + 5.0

        while not first_started.exists() and time.monotonic() < marker_deadline:
            time.sleep(0.05)

        assert first_started.exists()

        stop_result = run_cli(
            cli_environment,
            "worker",
            "stop",
        )

        assert "Stop requested for 1 worker(s)" in (stop_result.stdout)

        # The stop request is now durable. Allow the in-flight
        # command to finish so the worker can observe the request.
        release_file.touch()

        worker.wait(timeout=12.0)

        first_job = wait_for_job_state(
            cli_environment,
            "first-job",
            "completed",
            timeout=5.0,
        )
    finally:
        # Prevent the command from remaining blocked if an assertion fails.
        release_file.touch(exist_ok=True)
        force_cleanup(worker)

    pending_jobs = read_jobs(
        cli_environment,
        "pending",
    )

    assert worker.returncode == 0
    assert first_job["attempts"] == 1
    assert first_completed.read_text() == "first\n"
    assert [job["id"] for job in pending_jobs] == ["second-job"]
    assert not second_completed.exists()
    assert (
        read_jobs(
            cli_environment,
            "processing",
        )
        == []
    )


def test_json_list_writes_only_json_to_stdout(
    cli_environment: dict[str, str],
) -> None:
    """The required JSON mode emits one JSON array and no extra text."""
    enqueue_job(
        cli_environment,
        "json-job",
        "true",
    )

    result = run_cli(
        cli_environment,
        "list",
        "--state",
        "pending",
        "--json",
    )

    assert result.stderr == ""
    assert result.stdout.startswith("[")
    assert result.stdout.rstrip().endswith("]")

    jobs = json.loads(result.stdout)

    assert jobs == [
        {
            "id": "json-job",
            "command": "true",
            "state": "pending",
            "attempts": 0,
            "max_retries": 3,
            "created_at": jobs[0]["created_at"],
            "updated_at": jobs[0]["updated_at"],
            "next_run_at": jobs[0]["next_run_at"],
        }
    ]
