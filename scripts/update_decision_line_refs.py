"""Generate DECISIONS.md with verified source-code line references."""

from __future__ import annotations

from pathlib import Path
from string import Template

ROOT = Path(__file__).resolve().parents[1]

REPOSITORY_PATH = ROOT / "src" / "queuectl" / "repository.py"
WORKER_PATH = ROOT / "src" / "queuectl" / "worker.py"
CLI_PATH = ROOT / "src" / "queuectl" / "cli.py"
OUTPUT_PATH = ROOT / "DECISIONS.md"


def source_lines(path: Path) -> list[str]:
    """Read a UTF-8 source file as individual lines."""
    return path.read_text(encoding="utf-8").splitlines()


def function_range(path: Path, function_name: str) -> tuple[int, int]:
    """Return one-based start and end lines for a top-level function."""
    lines = source_lines(path)
    signature = f"def {function_name}("

    start_index: int | None = None

    for index, line in enumerate(lines):
        if line.startswith(signature):
            start_index = index
            break

    if start_index is None:
        raise RuntimeError(f"Could not find {function_name!r} in {path}.")

    end_index = len(lines) - 1

    for index in range(start_index + 1, len(lines)):
        if lines[index].startswith(("def ", "class ")):
            end_index = index - 1
            break

    return start_index + 1, end_index + 1


def find_line(
    path: Path,
    needle: str,
    start_line: int,
    end_line: int,
) -> int:
    """Locate text within a known one-based line range."""
    lines = source_lines(path)

    for line_number in range(start_line, end_line + 1):
        if needle in lines[line_number - 1]:
            return line_number

    raise RuntimeError(f"Could not find {needle!r} in {path}:{start_line}-{end_line}.")


def relative(path: Path) -> str:
    """Return a repository-relative POSIX path."""
    return path.relative_to(ROOT).as_posix()


claim_start, claim_end = function_range(REPOSITORY_PATH, "claim_next_job")
atomic_start = find_line(
    REPOSITORY_PATH,
    "UPDATE jobs",
    claim_start,
    claim_end,
)
atomic_end = find_line(
    REPOSITORY_PATH,
    "RETURNING id, command, lease_token",
    atomic_start,
    claim_end,
)

lease_start, lease_end = function_range(REPOSITORY_PATH, "renew_job_lease")
recovery_claim_start, recovery_claim_end = function_range(
    REPOSITORY_PATH,
    "claim_stale_job_for_recovery",
)
recovery_finish_start, recovery_finish_end = function_range(
    REPOSITORY_PATH,
    "finish_stale_job_recovery",
)
retry_start, retry_end = function_range(REPOSITORY_PATH, "retry_dead_job")
stop_start, stop_end = function_range(
    REPOSITORY_PATH,
    "request_all_workers_stop",
)
worker_recovery_start, worker_recovery_end = function_range(
    WORKER_PATH,
    "recover_one_stale_job",
)
worker_loop_start, worker_loop_end = function_range(WORKER_PATH, "worker_loop")
worker_start_start, worker_start_end = function_range(
    WORKER_PATH,
    "start_workers",
)
cli_start, cli_end = function_range(CLI_PATH, "run_command")

template = Template(
    """# QueueCTL Engineering Decisions

This document answers the five required design questions using references to
the current source tree. It is regenerated with:

```bash
python scripts/update_decision_line_refs.py
```

## Architecture summary

QueueCTL uses Python, SQLite in Write-Ahead Logging mode, independent
operating-system worker processes, durable worker rows, renewable job leases,
command process groups, and an append-only event history.

SQLite transactions—not Python locks—provide correctness across workers
started from different terminal sessions.

QueueCTL guarantees one valid QueueCTL lease owner at a time. For arbitrary
shell commands, crash recovery provides at-least-once execution. Universal
exactly-once external side effects are impossible unless the command or target
system is idempotent.

## 1. Which exact lines prevent duplicate claiming?

Relevant implementation:

- `$repository_path:$claim_start-$claim_end`
- Atomic SQL statement:
  `$repository_path:$atomic_start-$atomic_end`

The candidate selection and transition to `processing` occur in one
`UPDATE ... RETURNING` statement. The outer state predicate acts as a
compare-and-set guard. If another worker claims the job first, the second
worker updates zero rows and receives no job.

SQLite serializes conflicting writes across separate database connections and
separate OS processes. Completion, failure, and lease renewal also check the
unique `lease_token`, preventing a stale worker from overwriting a newer
owner's state.

## 2. What happens after SIGKILL?

Relevant implementation:

- Lease renewal: `$repository_path:$lease_start-$lease_end`
- Atomic stale-job recovery claim:
  `$repository_path:$recovery_claim_start-$recovery_claim_end`
- Recovery completion:
  `$repository_path:$recovery_finish_start-$recovery_finish_end`
- Recovery orchestration:
  `$worker_path:$worker_recovery_start-$worker_recovery_end`
- Worker scan loop:
  `$worker_path:$worker_loop_start-$worker_loop_end`

Recovery sequence:

1. A worker claims a job and stores its worker ID, lease token, lease expiry,
   PID, and process-group ID.
2. A heartbeat renews the lease while the command runs.
3. SIGKILL terminates the worker without cleanup.
4. The lease stops renewing and eventually expires.
5. A replacement worker starts a write transaction and assigns a unique
   recovery lease to the stale job.
6. QueueCTL kills the recorded command process group if it still exists.
7. Only after the old command is stopped does QueueCTL return the job to
   `pending`.
8. The job is claimed and executed again.
9. `recovery_claimed` and `recovered` events preserve the audit trail.

Default timing is a 15-second lease and a 1-second recovery scan. The designed
detection bound is therefore approximately 16 seconds plus short scheduling and
database overhead. The real SIGKILL test completed in 19 seconds, below the
required 60-second limit.

An interrupted command does not increment `attempts` because QueueCTL never
observed a completed exit code.

## 3. Does `dlq retry` reset attempts?

Implementation:

- `$repository_path:$retry_start-$retry_end`

Yes. `queuectl dlq retry <id>` resets the current-cycle `attempts` to zero and
returns the job to `pending`. It preserves `lifetime_attempts`.

This gives an operator-requested retry a fresh retry budget while retaining the
total number of completed executions for auditing.

## 4. How does `worker stop` work from another terminal?

Relevant implementation:

- Persisted stop request:
  `$repository_path:$stop_start-$stop_end`
- CLI dispatch:
  `$cli_path:$cli_start-$cli_end`
- Foreground signal handling:
  `$worker_path:$worker_start_start-$worker_start_end`

Each active worker has a row in the `workers` table. `queuectl worker stop`
sets `stop_requested = 1` and changes the status to `stopping`.

A worker finishes its current synchronous command, persists the result, checks
the durable stop flag, and exits without claiming another job.

Rejected alternatives:

- **PID files:** stale after crashes, vulnerable to PID reuse, and require
  extra locking for multiple worker sessions.
- **Signals only:** require reliable PID discovery and do not preserve a
  durable stop intention.
- **Unix-domain control socket:** requires a separate control-server lifecycle,
  socket cleanup, and ownership rules.

The database registry reuses QueueCTL's existing durable coordination layer and
works across terminal sessions.

## 5. What changes if priorities are added?

Components that remain unchanged:

- persistence and transactions;
- worker registration and stopping;
- lease ownership and heartbeats;
- crash recovery;
- retries and DLQ handling;
- command execution;
- event history.

Required changes:

1. Add a validated integer `priority` column.
2. Include priority in enqueue parsing and job output.
3. Add a migration and supporting index.
4. Change the candidate ordering to
   `priority DESC, created_at ASC, id ASC`.
5. Add starvation tests and decide whether aging is required.

Atomicity remains unchanged because priority changes candidate ordering, not the
single-statement state transition.

## Additional decisions

### Configuration snapshots

`max-retries` and `backoff-base` are copied into each job when enqueued. Later
configuration changes affect new jobs only, keeping existing lifecycles
deterministic.

### SQLite scope

SQLite is appropriate for a local multi-process queue. A multi-host distributed
queue would require distributed fencing, ownership, and failure-detection
semantics and is intentionally outside QueueCTL's scope.
"""
)

document = template.substitute(
    repository_path=relative(REPOSITORY_PATH),
    worker_path=relative(WORKER_PATH),
    cli_path=relative(CLI_PATH),
    claim_start=claim_start,
    claim_end=claim_end,
    atomic_start=atomic_start,
    atomic_end=atomic_end,
    lease_start=lease_start,
    lease_end=lease_end,
    recovery_claim_start=recovery_claim_start,
    recovery_claim_end=recovery_claim_end,
    recovery_finish_start=recovery_finish_start,
    recovery_finish_end=recovery_finish_end,
    retry_start=retry_start,
    retry_end=retry_end,
    stop_start=stop_start,
    stop_end=stop_end,
    worker_recovery_start=worker_recovery_start,
    worker_recovery_end=worker_recovery_end,
    worker_loop_start=worker_loop_start,
    worker_loop_end=worker_loop_end,
    worker_start_start=worker_start_start,
    worker_start_end=worker_start_end,
    cli_start=cli_start,
    cli_end=cli_end,
)

OUTPUT_PATH.write_text(document, encoding="utf-8")

print(f"Updated {OUTPUT_PATH}")
print(
    "Atomic claim SQL:",
    f"{relative(REPOSITORY_PATH)}:{atomic_start}-{atomic_end}",
)
print(
    "Crash recovery worker:",
    f"{relative(WORKER_PATH)}:{worker_recovery_start}-{worker_recovery_end}",
)
