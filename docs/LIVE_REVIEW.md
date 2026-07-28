# QueueCTL Live Review Runbook

This runbook provides a reproducible demonstration of the five required
QueueCTL scenarios. Run commands from the repository root after activating the
virtual environment.

```bash
cd /mnt/e/Flam/queuectl
source .venv/bin/activate
```

Use two WSL terminals when a foreground worker and operator commands must run
at the same time.

## Pre-review verification

```bash
git status
ruff format --check .
ruff check .
mypy src
pytest
```

Expected result:

```text
18 files already formatted
All checks passed!
Success: no issues found in 8 source files
20 passed
```

## Scenario 1: Basic job completes

### Terminal A — worker

```bash
export QUEUECTL_DB=/tmp/queuectl-review-basic.db
rm -f "$QUEUECTL_DB" "$QUEUECTL_DB-wal" "$QUEUECTL_DB-shm"

queuectl worker start --count 1
```

### Terminal B — operator

```bash
export QUEUECTL_DB=/tmp/queuectl-review-basic.db

queuectl enqueue   '{"id":"basic-1","command":"printf \"Hello from QueueCTL\\n\""}'

sleep 1

queuectl list --state completed --json
queuectl status
queuectl worker stop
```

Explain:

- the enqueue command returns before execution;
- the foreground worker claims the job;
- exit code `0` moves the job to `completed`;
- the database preserves the completed state.

## Scenario 2: Retry, exponential backoff, DLQ, and DLQ retry

### Terminal A — worker

```bash
export QUEUECTL_DB=/tmp/queuectl-review-retry.db
rm -f "$QUEUECTL_DB" "$QUEUECTL_DB-wal" "$QUEUECTL_DB-shm"
rm -f /tmp/queuectl-review-pass.marker

queuectl worker start --count 1
```

### Terminal B — operator

```bash
export QUEUECTL_DB=/tmp/queuectl-review-retry.db

queuectl config set max-retries 3
queuectl config set backoff-base 2

queuectl enqueue   '{"id":"retry-1","command":"test -f /tmp/queuectl-review-pass.marker"}'
```

Wait approximately eight seconds, then inspect the dead job:

```bash
queuectl dlq list
queuectl list --state dead --json
```

The three completed failed executions use delays based on:

```text
delay = backoff_base ^ attempts
```

Now make the command succeed and request a fresh retry cycle:

```bash
touch /tmp/queuectl-review-pass.marker
queuectl dlq retry retry-1

sleep 1

queuectl list --state completed --json
queuectl worker stop
```

Explain:

- failed executions increment `attempts`;
- retry eligibility is persisted through `next_run_at`;
- exhausting the retry budget moves the job to `dead`;
- `dlq retry` resets current-cycle `attempts` but preserves lifetime history.

## Scenario 3: Forty jobs across four workers without duplicate claims

### Terminal A — workers

```bash
export QUEUECTL_DB=/tmp/queuectl-review-concurrency.db
rm -f "$QUEUECTL_DB" "$QUEUECTL_DB-wal" "$QUEUECTL_DB-shm"
rm -f /tmp/queuectl-review-executions.log

queuectl worker start --count 4
```

### Terminal B — operator

```bash
export QUEUECTL_DB=/tmp/queuectl-review-concurrency.db

for i in $(seq 1 40); do
  queuectl enqueue     "{\"id\":\"job-$i\",\"command\":\"printf 'job-$i\\\\n' >> /tmp/queuectl-review-executions.log\"}"
done
```

Wait until all jobs complete:

```bash
until [ "$(
  queuectl list --state completed --json |
    python -c 'import json,sys; print(len(json.load(sys.stdin)))'
)" -eq 40 ]; do
  sleep 0.2
done
```

Verify all 40 commands executed once:

```bash
wc -l /tmp/queuectl-review-executions.log

sort /tmp/queuectl-review-executions.log |
  uniq -c |
  awk '$1 != 1 {print "duplicate or missing count:", $0}'

seq -f 'job-%g' 1 40 |
  sort > /tmp/queuectl-review-expected.txt

sort /tmp/queuectl-review-executions.log   > /tmp/queuectl-review-actual.txt

diff -u   /tmp/queuectl-review-expected.txt   /tmp/queuectl-review-actual.txt

queuectl status
queuectl worker stop
```

Expected:

- `wc -l` reports `40`;
- the `awk` command prints nothing;
- `diff` prints nothing;
- status reports 40 completed jobs and no processing jobs.

Explain that claiming is performed through one SQLite
`UPDATE ... RETURNING` state transition. Separate workers cannot both
successfully transition the same claimable row.

## Scenario 4: SIGKILL recovery within 60 seconds

Run the repository's isolated end-to-end test:

```bash
./scripts/manual_sigkill_recovery_test.sh
```

Expected result:

- a worker claims a long-running job;
- the worker is killed with `SIGKILL`;
- the lease expires;
- a replacement worker acquires the recovery lease;
- the old command process group is terminated;
- the job returns to `pending`;
- the replacement worker claims and completes it;
- total recovery time remains below 60 seconds.

The previously measured completion time was approximately 19 seconds.

Explain that crash recovery is at-least-once. QueueCTL prevents simultaneous
valid lease ownership, but arbitrary external shell-command side effects cannot
be universally exactly-once after a crash.

## Scenario 5: Persistence across process restart

### First terminal session

```bash
export QUEUECTL_DB=/tmp/queuectl-review-persistence.db
rm -f "$QUEUECTL_DB" "$QUEUECTL_DB-wal" "$QUEUECTL_DB-shm"

queuectl enqueue   '{"id":"persistent-1","command":"printf \"persistent job completed\\n\""}'

queuectl list --state pending --json
```

Close the terminal or start a new terminal without running a worker.

### New terminal session

```bash
cd /mnt/e/Flam/queuectl
source .venv/bin/activate
export QUEUECTL_DB=/tmp/queuectl-review-persistence.db

queuectl list --state pending --json
queuectl worker start --count 1
```

In another terminal using the same `QUEUECTL_DB`:

```bash
export QUEUECTL_DB=/tmp/queuectl-review-persistence.db

sleep 1
queuectl list --state completed --json
queuectl worker stop
```

Explain that job and configuration state live in SQLite rather than process
memory, so independent CLI and worker processes observe the same durable state.

## Source-code questions to prepare for

### What prevents duplicate claiming?

Show `claim_next_job` in:

```text
src/queuectl/repository.py
```

Explain the single `UPDATE ... RETURNING` statement, state predicate, and
lease-token fencing.

### What happens after SIGKILL?

Show:

```text
src/queuectl/worker.py
src/queuectl/repository.py
```

Explain heartbeat cessation, lease expiry, atomic recovery claim, old process
group termination, and requeue.

### Does DLQ retry reset attempts?

Yes. It resets current-cycle `attempts` to zero and preserves
`lifetime_attempts`.

### How does worker stop work across terminals?

The CLI persists `stop_requested` in the workers table. A worker finishes its
current command, observes the durable flag, and exits before claiming another
job.

### What changes when priorities are added?

Add a validated priority field, database migration, index, CLI/output support,
and update candidate ordering. Lease ownership, recovery, retries, and command
execution remain unchanged.

See `DECISIONS.md` for exact generated source-line references.

## Final submission checklist

- [ ] Public repository is accessible
- [ ] Default branch is `main`
- [ ] GitHub Actions is green
- [ ] README renders correctly
- [ ] DECISIONS.md contains all five design answers
- [ ] Full incremental commit history is visible
- [ ] Fresh-clone installation succeeds
- [ ] Ruff passes
- [ ] mypy passes
- [ ] All 20 tests pass
- [ ] Five live-review scenarios have been rehearsed
- [ ] No credentials, tokens, databases, or generated caches are tracked
