# QueueCTL

QueueCTL is a persistent, crash-resilient command-line background job queue for
running shell commands across multiple operating-system worker processes.

It provides:

- durable SQLite-backed job storage;
- foreground worker processes started from one or more terminals;
- atomic cross-process job claiming;
- configurable retries with exponential backoff;
- a Dead Letter Queue (DLQ);
- graceful shutdown through `SIGINT`, `SIGTERM`, or `queuectl worker stop`;
- lease-based recovery after abrupt worker failure, including `SIGKILL`;
- strict JSON output for automated integration.

## Requirements

- Linux or WSL2
- Python 3.11 or newer
- Bash
- SQLite 3.35 or newer

The implementation is developed and tested with Python 3.12.

## Installation

Clone the repository and enter the project directory:

```bash
git clone https://github.com/Jahnava777/queuectl.git
cd queuectl
```

Create and activate a virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

Install QueueCTL in editable mode with development tools:

```bash
python -m pip install -e ".[dev]"
```

Verify the installation:

```bash
queuectl --version
queuectl --help
```

## Database location

By default, QueueCTL stores its database at:

```text
~/.queuectl/queuectl.db
```

For development, testing, or isolated environments, set `QUEUECTL_DB`:

```bash
export QUEUECTL_DB="$PWD/data/queuectl-dev.db"
```

QueueCTL creates the parent directory and database schema automatically.

## Quick start

### Enqueue a job

```bash
queuectl enqueue '{"id":"job1","command":"echo Hello World"}'
```

A job may override the configured retry limit:

```bash
queuectl enqueue \
  '{"id":"job2","command":"exit 1","max_retries":5}'
```

### Start workers

Run workers in the foreground:

```bash
queuectl worker start --count 3
```

The command blocks until the workers are stopped.

Use `Ctrl+C` or send `SIGTERM` for graceful shutdown. Workers finish their
current in-flight command before exiting.

### Stop workers from another terminal

```bash
queuectl worker stop
```

The stop request is persisted in SQLite and is visible to workers running in
other terminal sessions.

### Inspect queue status

```bash
queuectl status
```

Example:

```text
QueueCTL status
pending: 2
processing: 1
completed: 8
failed: 0
dead: 1
active_workers: 3
```

### List jobs

Human-readable output:

```bash
queuectl list --state pending
```

Strict JSON output:

```bash
queuectl list --state pending --json
```

`--json` prints one JSON array to standard output and no additional standard
output text.

### Configure retries

```bash
queuectl config set max-retries 3
queuectl config set backoff-base 2
```

Configuration is persisted. `max-retries` and `backoff-base` are copied into a
job when it is enqueued, so later configuration changes affect new jobs only.

### Work with the Dead Letter Queue

List dead jobs:

```bash
queuectl dlq list
```

Retry a dead job:

```bash
queuectl dlq retry job2
```

A DLQ retry resets the current retry-cycle `attempts` to zero while preserving
the job's lifetime execution history.

## Job lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> processing: atomic claim
    failed --> processing: backoff elapsed
    processing --> completed: exit code 0
    processing --> failed: non-zero exit code and retries remain
    processing --> dead: retry budget exhausted
    processing --> pending: expired lease recovered
    dead --> pending: dlq retry
```

States:

| State | Meaning |
|---|---|
| `pending` | Waiting for an eligible worker |
| `processing` | Currently owned by a worker lease |
| `completed` | Command exited with code `0` |
| `failed` | Retryable failure waiting for `next_run_at` |
| `dead` | Retry budget exhausted |

## Retry semantics

For a completed failed attempt:

```text
delay = backoff_base ^ attempts
```

With the default base of `2`:

| Failed attempt | Next action |
|---:|---|
| 1 | retry after 2 seconds |
| 2 | retry after 4 seconds |
| 3 | retry after 8 seconds, when the retry budget permits |

After `max_retries` failed attempts, the job moves to `dead`.

## Architecture

```mermaid
flowchart LR
    CLI[queuectl CLI] --> DB[(SQLite WAL database)]
    W1[Worker process 1] --> DB
    W2[Worker process 2] --> DB
    WN[Worker process N] --> DB

    W1 --> C1[Shell command process group]
    W2 --> C2[Shell command process group]
    WN --> CN[Shell command process group]

    DB --> E[Job events]
    DB --> L[Leases and heartbeats]
    DB --> R[Retry and DLQ state]
```

Main components:

- `cli.py`: command parsing, output contract, and command dispatch;
- `database.py`: SQLite connection setup, schema initialization, and migrations;
- `repository.py`: durable state transitions and atomic SQL operations;
- `worker.py`: worker lifecycle, command execution, heartbeats, and recovery;
- `models.py`: validated input and public job representations;
- `config.py`: persisted configuration validation.

## Why claiming is atomic

QueueCTL claims a job through one SQLite `UPDATE ... RETURNING` statement.

The statement:

1. selects the oldest eligible job;
2. verifies that it is still claimable;
3. changes its state to `processing`;
4. records the worker ID and a unique lease token;
5. returns the job only when the update succeeds.

Workers started from separate terminals use separate database connections, but
SQLite serializes conflicting writes. A second worker therefore cannot
successfully claim the same state transition.

Completion, failure, lease renewal, and recovery updates also verify the lease
token. A stale worker cannot overwrite a job after ownership changes.

See [DECISIONS.md](DECISIONS.md) for exact source-line references and detailed
trade-offs.

## Crash recovery

Each processing job has a renewable lease.

Default timing:

- heartbeat interval: 3 seconds;
- processing lease: 15 seconds;
- recovery scan interval: 1 second;
- stale worker threshold: 20 seconds.

When a worker is killed with `SIGKILL`:

1. its heartbeat stops;
2. the processing lease expires;
3. a replacement worker atomically acquires a recovery lease;
4. QueueCTL terminates the recorded command process group if it still exists;
5. the job returns to `pending`;
6. the job is claimed and executed again.

The manual end-to-end test recovered and completed a killed job in 19 seconds,
below the required 60-second limit.

Run it with:

```bash
./scripts/manual_sigkill_recovery_test.sh
```

## Delivery guarantees

QueueCTL guarantees:

- durable job state across CLI and worker restarts;
- one valid QueueCTL lease owner per job at a time;
- no legitimate concurrent claim by two workers;
- recovery of expired `processing` jobs;
- at-least-once command execution across abrupt crashes.

QueueCTL does not claim universal exactly-once external side effects. A process
may perform an external side effect and crash before QueueCTL durably records
completion. Commands that modify external systems should therefore be
idempotent or use their own idempotency key.

## Testing

Run linting:

```bash
ruff check .
```

Run static type checking:

```bash
mypy src
```

Run the complete test suite:

```bash
pytest
```

Run only unit tests:

```bash
pytest tests/unit -q
```

Run the black-box live-review simulation:

```bash
pytest tests/integration/test_blackbox_cli.py -v
```

The black-box suite drives the installed `queuectl` executable and verifies:

1. a basic job completes;
2. a failed job retries and enters the DLQ;
3. many jobs execute exactly once across multiple workers;
4. a job recovers after its worker is killed;
5. jobs survive process restarts.

## Project structure

```text
queuectl/
├── src/queuectl/
│   ├── __init__.py
│   ├── cli.py
│   ├── config.py
│   ├── database.py
│   ├── exceptions.py
│   ├── models.py
│   ├── repository.py
│   └── worker.py
├── tests/
│   ├── unit/
│   └── integration/
├── scripts/
│   ├── manual_sigkill_recovery_test.sh
│   └── update_decision_line_refs.py
├── DECISIONS.md
├── README.md
└── pyproject.toml
```

## Development checks before committing

```bash
ruff check .
mypy src
pytest
git status
```

## Design documentation

[DECISIONS.md](DECISIONS.md) answers:

1. which exact lines prevent duplicate job claiming;
2. how recovery works after `SIGKILL`;
3. whether DLQ retry resets attempts;
4. why database-backed worker stopping was chosen;
5. what changes when priorities are added.

Regenerate its source-line references after moving relevant functions:

```bash
python scripts/update_decision_line_refs.py
```

## Security note

Jobs are intentionally executed through Bash because shell execution is part of
the assignment contract. QueueCTL must therefore only accept jobs from trusted
operators. It is not a sandbox and does not attempt to isolate untrusted shell
commands.
