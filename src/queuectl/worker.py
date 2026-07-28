"""Foreground multi-process worker execution for QueueCTL."""

from __future__ import annotations

import multiprocessing as mp
import os
import signal
import socket
import subprocess
import threading
import time
from types import FrameType
from typing import Protocol
from uuid import uuid4

from queuectl.database import database_session
from queuectl.exceptions import ValidationError
from queuectl.models import ClaimedJob
from queuectl.repository import (
    claim_next_job,
    claim_stale_job_for_recovery,
    complete_job,
    fail_job,
    finish_stale_job_recovery,
    mark_stale_workers_stopped,
    mark_worker_stopped,
    register_worker,
    renew_job_lease,
    set_job_process_metadata,
    touch_worker,
    worker_stop_requested,
)

POLL_INTERVAL_SECONDS = 0.25
WORKER_HEARTBEAT_INTERVAL_SECONDS = 3.0
JOB_LEASE_SECONDS = 15.0
RECOVERY_SCAN_INTERVAL_SECONDS = 1.0
WORKER_STALE_SECONDS = 20.0


class StopSignal(Protocol):
    """Structural type shared by threading and multiprocessing events."""

    def is_set(self) -> bool:
        """Return whether stopping has been requested."""

    def set(self) -> None:
        """Request stopping."""

    def wait(self, timeout: float | None = None) -> bool:
        """Wait until set or until timeout expires."""


def build_worker_id(worker_number: int) -> str:
    """Create a unique, inspectable worker identifier."""
    return f"{socket.gethostname()}:{os.getpid()}:{worker_number}:{uuid4().hex[:8]}"


def lease_heartbeat_loop(
    worker_id: str,
    job: ClaimedJob,
    stop_heartbeat: threading.Event,
) -> None:
    """Renew a processing lease while a command is running."""
    while not stop_heartbeat.wait(WORKER_HEARTBEAT_INTERVAL_SECONDS):
        with database_session() as connection:
            renewed = renew_job_lease(
                connection,
                worker_id,
                job,
                JOB_LEASE_SECONDS,
            )

        if not renewed:
            return


def execute_claimed_job(
    worker_id: str,
    job: ClaimedJob,
) -> None:
    """Execute a claimed shell command and persist its result."""
    try:
        process = subprocess.Popen(
            job.command,
            shell=True,
            executable="/bin/bash",
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            start_new_session=True,
        )
    except OSError as exc:
        with database_session() as connection:
            fail_job(
                connection,
                job,
                127,
                "",
                str(exc),
            )
        return

    # start_new_session=True makes the child process the leader
    # of its own process group, so PID and PGID are the same.
    with database_session() as connection:
        metadata_saved = set_job_process_metadata(
            connection,
            job,
            process.pid,
            process.pid,
        )

    if not metadata_saved:
        os.killpg(process.pid, signal.SIGTERM)
        process.wait()
        raise RuntimeError(f"worker lost ownership of job {job.job_id}")

    heartbeat_stop = threading.Event()
    heartbeat_thread = threading.Thread(
        target=lease_heartbeat_loop,
        args=(worker_id, job, heartbeat_stop),
        name=f"lease-heartbeat-{job.job_id}",
        daemon=True,
    )
    heartbeat_thread.start()

    stdout_text, stderr_text = process.communicate()

    heartbeat_stop.set()
    heartbeat_thread.join(timeout=WORKER_HEARTBEAT_INTERVAL_SECONDS + 1.0)

    stdout_value = stdout_text or ""
    stderr_value = stderr_text or ""

    with database_session() as connection:
        if process.returncode == 0:
            updated = complete_job(
                connection,
                job,
                process.returncode,
                stdout_value,
                stderr_value,
            )
        else:
            updated = fail_job(
                connection,
                job,
                process.returncode,
                stdout_value,
                stderr_value,
            )

    if not updated:
        raise RuntimeError(f"could not persist result for job {job.job_id}")


def terminate_stale_process_group(
    process_group_id: int | None,
) -> str:
    """Terminate a command left behind by a crashed worker."""
    if process_group_id is None:
        return "no-process-group"

    try:
        os.killpg(
            process_group_id,
            signal.SIGKILL,
        )
    except ProcessLookupError:
        return "already-exited"
    except PermissionError as exc:
        raise RuntimeError(
            f"permission denied while terminating process group {process_group_id}"
        ) from exc

    return "sigkill-sent"


def recover_one_stale_job(
    recovery_worker_id: str,
) -> bool:
    """Recover one job whose processing lease has expired."""
    with database_session() as connection:
        mark_stale_workers_stopped(
            connection,
            WORKER_STALE_SECONDS,
        )

        recovery = claim_stale_job_for_recovery(
            connection,
            recovery_worker_id,
            JOB_LEASE_SECONDS,
        )

    if recovery is None:
        return False

    termination_result = terminate_stale_process_group(recovery.process_group_id)

    with database_session() as connection:
        recovered = finish_stale_job_recovery(
            connection,
            recovery,
            termination_result,
        )

    if not recovered:
        raise RuntimeError(f"lost recovery ownership for job {recovery.job_id}")

    return True


def process_one_available_job(
    worker_id: str,
) -> bool:
    """Claim and execute one job, returning whether work was found."""
    with database_session() as connection:
        job = claim_next_job(
            connection,
            worker_id,
            JOB_LEASE_SECONDS,
        )

    if job is None:
        return False

    execute_claimed_job(worker_id, job)
    return True


def worker_loop(
    stop_signal: StopSignal,
    worker_number: int,
) -> None:
    """Run one operating-system worker process."""
    worker_id = build_worker_id(worker_number)

    with database_session() as connection:
        register_worker(
            connection,
            worker_id,
            os.getpid(),
        )

    next_idle_heartbeat = 0.0
    next_recovery_scan = 0.0

    try:
        while not stop_signal.is_set():
            with database_session() as connection:
                if worker_stop_requested(
                    connection,
                    worker_id,
                ):
                    break

            now = time.monotonic()

            if now >= next_recovery_scan:
                while recover_one_stale_job(worker_id):
                    pass

                next_recovery_scan = now + RECOVERY_SCAN_INTERVAL_SECONDS

            if now >= next_idle_heartbeat:
                with database_session() as connection:
                    touch_worker(
                        connection,
                        worker_id,
                    )

                next_idle_heartbeat = now + WORKER_HEARTBEAT_INTERVAL_SECONDS

            processed = process_one_available_job(worker_id)

            if not processed:
                stop_signal.wait(POLL_INTERVAL_SECONDS)
    finally:
        with database_session() as connection:
            mark_worker_stopped(
                connection,
                worker_id,
            )


def child_worker_entry(
    stop_signal: StopSignal,
    worker_number: int,
) -> None:
    """Entry point for child worker processes."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)

    worker_loop(
        stop_signal,
        worker_number,
    )


def start_workers(count: int) -> int:
    """Run the requested workers in the foreground."""
    if not 1 <= count <= 64:
        raise ValidationError("worker count must be between 1 and 64")

    context = mp.get_context("fork")
    stop_signal = context.Event()

    previous_sigint = signal.getsignal(signal.SIGINT)
    previous_sigterm = signal.getsignal(signal.SIGTERM)

    def request_shutdown(
        _signal_number: int,
        _frame: FrameType | None,
    ) -> None:
        stop_signal.set()

    signal.signal(
        signal.SIGINT,
        request_shutdown,
    )
    signal.signal(
        signal.SIGTERM,
        request_shutdown,
    )

    child_processes = []

    try:
        for worker_number in range(1, count):
            child_process = context.Process(
                target=child_worker_entry,
                args=(stop_signal, worker_number),
                name=f"queuectl-worker-{worker_number}",
            )
            child_process.start()
            child_processes.append(child_process)

        print(f"Started {count} worker(s) in the foreground. Press Ctrl+C to stop.")

        # The foreground process is also worker zero.
        worker_loop(
            stop_signal,
            0,
        )
    finally:
        stop_signal.set()

        for child_process in child_processes:
            child_process.join()

        signal.signal(
            signal.SIGINT,
            previous_sigint,
        )
        signal.signal(
            signal.SIGTERM,
            previous_sigterm,
        )

    return 0
