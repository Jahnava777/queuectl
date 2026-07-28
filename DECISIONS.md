# QueueCTL Engineering Decisions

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

- `src/queuectl/repository.py:569-662`
- Atomic SQL statement:
  `src/queuectl/repository.py:582-615`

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

- Lease renewal: `src/queuectl/repository.py:693-735`
- Atomic stale-job recovery claim:
  `src/queuectl/repository.py:358-481`
- Recovery completion:
  `src/queuectl/repository.py:482-568`
- Recovery orchestration:
  `src/queuectl/worker.py:182-215`
- Worker scan loop:
  `src/queuectl/worker.py:234-288`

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

- `src/queuectl/repository.py:922-965`

Yes. `queuectl dlq retry <id>` resets the current-cycle `attempts` to zero and
returns the job to `pending`. It preserves `lifetime_attempts`.

This gives an operator-requested retry a fresh retry budget while retaining the
total number of completed executions for auditing.

## 4. How does `worker stop` work from another terminal?

Relevant implementation:

- Persisted stop request:
  `src/queuectl/repository.py:278-297`
- CLI dispatch:
  `src/queuectl/cli.py:154-257`
- Foreground signal handling:
  `src/queuectl/worker.py:303-363`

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
