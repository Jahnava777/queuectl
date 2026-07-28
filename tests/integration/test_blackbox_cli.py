"""Black-box tests that drive the installed QueueCTL executable."""

from __future__ import annotations

import json
import os
import shlex
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from textwrap import dedent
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
    """Create an isolated environment and database for each test."""
    environment = os.environ.copy()
    environment["QUEUECTL_DB"] = str(tmp_path / "queuectl-blackbox.db")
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


def read_jobs(
    environment: dict[str, str],
    state: str,
) -> list[dict[str, object]]:
    """Read jobs through the required JSON CLI interface."""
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


def enqueue_job(
    environment: dict[str, str],
    job_id: str,
    command: str,
    max_retries: int | None = None,
) -> None:
    """Enqueue one job through the public CLI."""
    payload: dict[str, object] = {
        "id": job_id,
        "command": command,
    }

    if max_retries is not None:
        payload["max_retries"] = max_retries

    run_cli(
        environment,
        "enqueue",
        json.dumps(
            payload,
            separators=(",", ":"),
        ),
    )


def start_worker(
    environment: dict[str, str],
    count: int = 1,
) -> subprocess.Popen[str]:
    """Start foreground workers in a separate process session."""
    return subprocess.Popen(
        [
            QUEUECTL_EXECUTABLE,
            "worker",
            "start",
            "--count",
            str(count),
        ],
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )


def worker_output(
    worker: subprocess.Popen[str],
) -> str:
    """Read worker output after it has exited."""
    if worker.stdout is None:
        return ""

    return worker.stdout.read()


def stop_worker(
    environment: dict[str, str],
    worker: subprocess.Popen[str],
    timeout: float = 10.0,
) -> None:
    """Stop workers gracefully, with a forced cleanup fallback."""
    if worker.poll() is not None:
        return

    run_cli(
        environment,
        "worker",
        "stop",
        check=False,
    )

    try:
        worker.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(
            worker.pid,
            signal.SIGKILL,
        )
        worker.wait(timeout=5.0)


def wait_for_job_state(
    environment: dict[str, str],
    job_id: str,
    state: str,
    timeout: float,
) -> dict[str, object]:
    """Wait until one job reaches a requested state."""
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

        time.sleep(0.2)

    raise AssertionError(
        f"Job {job_id!r} did not reach state "
        f"{state!r} within {timeout} seconds. "
        f"Last jobs in that state: {last_jobs!r}"
    )


def wait_for_state_count(
    environment: dict[str, str],
    state: str,
    expected_count: int,
    timeout: float,
) -> list[dict[str, object]]:
    """Wait until a state contains the expected number of jobs."""
    deadline = time.monotonic() + timeout
    jobs: list[dict[str, object]] = []

    while time.monotonic() < deadline:
        jobs = read_jobs(
            environment,
            state,
        )

        if len(jobs) == expected_count:
            return jobs

        time.sleep(0.2)

    raise AssertionError(
        f"Expected {expected_count} {state} jobs, "
        f"but observed {len(jobs)} after "
        f"{timeout} seconds: {jobs!r}"
    )


def kill_recorded_process_groups(
    database_path: Path,
) -> None:
    """Best-effort cleanup for orphan commands after failed tests."""
    if not database_path.exists():
        return

    connection = sqlite3.connect(database_path)

    try:
        rows = connection.execute(
            """
            SELECT DISTINCT process_group_id
            FROM jobs
            WHERE process_group_id IS NOT NULL
            """
        ).fetchall()
    finally:
        connection.close()

    for row in rows:
        process_group_id = int(row[0])

        try:
            os.killpg(
                process_group_id,
                signal.SIGKILL,
            )
        except ProcessLookupError:
            pass


def test_basic_job_completes(
    cli_environment: dict[str, str],
    tmp_path: Path,
) -> None:
    """Scenario 1: a basic job completes successfully."""
    output_file = tmp_path / "basic-result.txt"

    command = f"printf 'basic-ok\\n' > {shlex.quote(str(output_file))}"

    enqueue_job(
        cli_environment,
        "basic-job",
        command,
    )

    worker = start_worker(cli_environment)

    try:
        completed = wait_for_job_state(
            cli_environment,
            "basic-job",
            "completed",
            timeout=15.0,
        )
    finally:
        stop_worker(
            cli_environment,
            worker,
        )

    assert completed["attempts"] == 1
    assert output_file.read_text() == "basic-ok\n"


def test_failing_job_retries_and_enters_dlq(
    cli_environment: dict[str, str],
) -> None:
    """Scenario 2: a failing job retries and becomes dead."""
    run_cli(
        cli_environment,
        "config",
        "set",
        "max-retries",
        "2",
    )
    run_cli(
        cli_environment,
        "config",
        "set",
        "backoff-base",
        "1",
    )

    enqueue_job(
        cli_environment,
        "failing-job",
        "exit 17",
    )

    worker = start_worker(cli_environment)

    try:
        dead_job = wait_for_job_state(
            cli_environment,
            "failing-job",
            "dead",
            timeout=12.0,
        )
    finally:
        stop_worker(
            cli_environment,
            worker,
        )

    assert dead_job["attempts"] == 2
    assert dead_job["max_retries"] == 2
    assert (
        read_jobs(
            cli_environment,
            "failed",
        )
        == []
    )


def test_many_jobs_execute_once_across_workers(
    cli_environment: dict[str, str],
    tmp_path: Path,
) -> None:
    """Scenario 3: many jobs execute exactly once."""
    execution_log = tmp_path / "execution.log"
    recorder_script = tmp_path / "record_execution.py"

    recorder_script.write_text(
        dedent(
            """\
            import os
            import sys
            import time

            time.sleep(0.02)
            line = (sys.argv[2] + "\\n").encode()
            descriptor = os.open(
                sys.argv[1],
                os.O_WRONLY | os.O_CREAT | os.O_APPEND,
                0o600,
            )
            try:
                os.write(descriptor, line)
            finally:
                os.close(descriptor)
            """
        )
    )

    job_ids = [f"parallel-job-{index:02d}" for index in range(40)]

    for job_id in job_ids:
        command = " ".join(
            [
                shlex.quote(sys.executable),
                shlex.quote(str(recorder_script)),
                shlex.quote(str(execution_log)),
                shlex.quote(job_id),
            ]
        )

        enqueue_job(
            cli_environment,
            job_id,
            command,
        )

    worker = start_worker(
        cli_environment,
        count=4,
    )

    try:
        completed_jobs = wait_for_state_count(
            cli_environment,
            "completed",
            expected_count=len(job_ids),
            timeout=30.0,
        )
    finally:
        stop_worker(
            cli_environment,
            worker,
            timeout=15.0,
        )

    assert len(completed_jobs) == len(job_ids)
    assert (
        read_jobs(
            cli_environment,
            "pending",
        )
        == []
    )
    assert (
        read_jobs(
            cli_environment,
            "processing",
        )
        == []
    )
    assert (
        read_jobs(
            cli_environment,
            "failed",
        )
        == []
    )
    assert (
        read_jobs(
            cli_environment,
            "dead",
        )
        == []
    )

    execution_ids = execution_log.read_text().splitlines()

    assert len(execution_ids) == len(job_ids)
    assert Counter(execution_ids) == Counter(job_ids)

    for job_id in job_ids:
        assert execution_ids.count(job_id) == 1


def test_sigkill_job_is_recovered(
    cli_environment: dict[str, str],
    tmp_path: Path,
) -> None:
    """Scenario 4: a SIGKILLed worker's job is recovered."""
    database_path = Path(cli_environment["QUEUECTL_DB"])
    first_attempt_marker = tmp_path / "first-attempt.marker"
    recovery_result = tmp_path / "recovery-result.txt"

    marker_path = shlex.quote(str(first_attempt_marker))
    result_path = shlex.quote(str(recovery_result))

    command = (
        f"if [ ! -f {marker_path} ]; then "
        f"touch {marker_path}; "
        "sleep 30; "
        "else "
        f"printf 'recovered\\n' > {result_path}; "
        "fi"
    )

    enqueue_job(
        cli_environment,
        "crash-job",
        command,
    )

    crashed_worker = start_worker(cli_environment)
    replacement_worker: subprocess.Popen[str] | None = None

    try:
        wait_for_job_state(
            cli_environment,
            "crash-job",
            "processing",
            timeout=15.0,
        )

        marker_deadline = time.monotonic() + 5.0

        while not first_attempt_marker.exists() and time.monotonic() < marker_deadline:
            time.sleep(0.1)

        assert first_attempt_marker.exists()

        os.kill(
            crashed_worker.pid,
            signal.SIGKILL,
        )
        crashed_worker.wait(timeout=5.0)

        recovery_started = time.monotonic()

        replacement_worker = start_worker(cli_environment)

        completed = wait_for_job_state(
            cli_environment,
            "crash-job",
            "completed",
            timeout=50.0,
        )

        recovery_duration = time.monotonic() - recovery_started
    finally:
        if replacement_worker is not None:
            stop_worker(
                cli_environment,
                replacement_worker,
            )

        if crashed_worker.poll() is None:
            os.kill(
                crashed_worker.pid,
                signal.SIGKILL,
            )
            crashed_worker.wait(timeout=5.0)

        kill_recorded_process_groups(database_path)

    assert recovery_duration < 60.0
    assert completed["attempts"] == 1
    assert recovery_result.read_text() == "recovered\n"
    assert (
        read_jobs(
            cli_environment,
            "processing",
        )
        == []
    )


def test_jobs_survive_process_restart(
    cli_environment: dict[str, str],
    tmp_path: Path,
) -> None:
    """Scenario 5: persisted jobs survive full CLI restarts."""
    output_file = tmp_path / "restart-result.txt"

    command = f"printf 'persisted\\n' > {shlex.quote(str(output_file))}"

    enqueue_job(
        cli_environment,
        "restart-job",
        command,
    )

    # This is a separate QueueCTL process from the enqueue process.
    pending_jobs = read_jobs(
        cli_environment,
        "pending",
    )

    assert len(pending_jobs) == 1
    assert pending_jobs[0]["id"] == "restart-job"

    worker = start_worker(cli_environment)

    try:
        completed = wait_for_job_state(
            cli_environment,
            "restart-job",
            "completed",
            timeout=15.0,
        )
    finally:
        stop_worker(
            cli_environment,
            worker,
        )

    # Read again through another fresh QueueCTL process.
    persisted_jobs = read_jobs(
        cli_environment,
        "completed",
    )

    assert completed["id"] == "restart-job"
    assert persisted_jobs == [completed]
    assert output_file.read_text() == "persisted\n"
    assert Path(cli_environment["QUEUECTL_DB"]).exists()
