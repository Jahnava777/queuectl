#!/usr/bin/env bash

set -Eeuo pipefail

PROJECT_ROOT="$(pwd)"
TEST_DIR="$(mktemp -d "$PROJECT_ROOT/data/sigkill-test.XXXXXX")"

export QUEUECTL_DB="$TEST_DIR/queuectl.db"

JOB_ID="sigkill-job-$(date +%s)"
MARKER_FILE="$TEST_DIR/first-attempt.marker"
RESULT_FILE="$TEST_DIR/recovery-result.txt"
CRASHED_LOG="$TEST_DIR/crashed-worker.log"
RECOVERY_LOG="$TEST_DIR/recovery-worker.log"

CRASHED_WORKER_PID=""
RECOVERY_WORKER_PID=""

job_state() {
    python - "$QUEUECTL_DB" "$JOB_ID" <<'PY'
import sqlite3
import sys

database_path = sys.argv[1]
job_id = sys.argv[2]

connection = sqlite3.connect(database_path)

row = connection.execute(
    """
    SELECT state
    FROM jobs
    WHERE id = ?
    """,
    (job_id,),
).fetchone()

connection.close()

print(row[0] if row is not None else "missing")
PY
}

cleanup() {
    queuectl worker stop >/dev/null 2>&1 || true

    if [[ -n "$RECOVERY_WORKER_PID" ]]; then
        kill "$RECOVERY_WORKER_PID" >/dev/null 2>&1 || true
        wait "$RECOVERY_WORKER_PID" >/dev/null 2>&1 || true
    fi

    if [[ -n "$CRASHED_WORKER_PID" ]]; then
        kill "$CRASHED_WORKER_PID" >/dev/null 2>&1 || true
        wait "$CRASHED_WORKER_PID" >/dev/null 2>&1 || true
    fi
}

trap cleanup EXIT

JOB_JSON="$(
    python - "$JOB_ID" "$MARKER_FILE" "$RESULT_FILE" <<'PY'
import json
import shlex
import sys

job_id = sys.argv[1]
marker_file = shlex.quote(sys.argv[2])
result_file = shlex.quote(sys.argv[3])

command = (
    f"if [ ! -f {marker_file} ]; then "
    f"touch {marker_file}; "
    "sleep 30; "
    "else "
    f"printf 'recovered\\n' > {result_file}; "
    "fi"
)

print(
    json.dumps(
        {
            "id": job_id,
            "command": command,
            "max_retries": 3,
        }
    )
)
PY
)"

echo "Test directory: $TEST_DIR"
echo "Job ID: $JOB_ID"

queuectl enqueue "$JOB_JSON"

echo "Starting the worker that will be killed..."

queuectl worker start --count 1 \
    >"$CRASHED_LOG" 2>&1 &

CRASHED_WORKER_PID=$!

CLAIM_DEADLINE=$((SECONDS + 15))

while (( SECONDS < CLAIM_DEADLINE )); do
    CURRENT_STATE="$(job_state)"

    if [[ "$CURRENT_STATE" == "processing" && -f "$MARKER_FILE" ]]; then
        break
    fi

    sleep 0.25
done

CURRENT_STATE="$(job_state)"

if [[ "$CURRENT_STATE" != "processing" ]]; then
    echo "FAIL: job was not claimed by the first worker."
    cat "$CRASHED_LOG"
    exit 1
fi

if [[ ! -f "$MARKER_FILE" ]]; then
    echo "FAIL: the first command attempt did not start."
    cat "$CRASHED_LOG"
    exit 1
fi

echo "Job is processing."
echo "Sending SIGKILL to worker PID $CRASHED_WORKER_PID..."

kill -9 "$CRASHED_WORKER_PID"
wait "$CRASHED_WORKER_PID" >/dev/null 2>&1 || true
CRASHED_WORKER_PID=""

RECOVERY_STARTED_AT="$(date +%s)"

echo "Starting a replacement worker..."

queuectl worker start --count 1 \
    >"$RECOVERY_LOG" 2>&1 &

RECOVERY_WORKER_PID=$!

RECOVERY_DEADLINE=$((SECONDS + 55))

while (( SECONDS < RECOVERY_DEADLINE )); do
    CURRENT_STATE="$(job_state)"

    if [[ "$CURRENT_STATE" == "completed" ]]; then
        break
    fi

    if [[ "$CURRENT_STATE" == "dead" ]]; then
        echo "FAIL: recovered job entered the DLQ."
        cat "$RECOVERY_LOG"
        exit 1
    fi

    sleep 0.5
done

RECOVERY_FINISHED_AT="$(date +%s)"
RECOVERY_SECONDS=$((RECOVERY_FINISHED_AT - RECOVERY_STARTED_AT))

CURRENT_STATE="$(job_state)"

if [[ "$CURRENT_STATE" != "completed" ]]; then
    echo "FAIL: job did not complete after crash recovery."
    echo "Final state: $CURRENT_STATE"
    echo "--- Crashed worker log ---"
    cat "$CRASHED_LOG"
    echo "--- Recovery worker log ---"
    cat "$RECOVERY_LOG"
    exit 1
fi

queuectl worker stop
wait "$RECOVERY_WORKER_PID"
RECOVERY_WORKER_PID=""

python - \
    "$QUEUECTL_DB" \
    "$JOB_ID" \
    "$RESULT_FILE" \
    "$RECOVERY_SECONDS" <<'PY'
import sqlite3
import sys
from pathlib import Path

database_path = sys.argv[1]
job_id = sys.argv[2]
result_path = Path(sys.argv[3])
recovery_seconds = int(sys.argv[4])

connection = sqlite3.connect(database_path)
connection.row_factory = sqlite3.Row

job = connection.execute(
    """
    SELECT
        state,
        attempts,
        lifetime_attempts,
        exit_code,
        claimed_by,
        lease_token,
        process_group_id
    FROM jobs
    WHERE id = ?
    """,
    (job_id,),
).fetchone()

events = connection.execute(
    """
    SELECT event_type
    FROM job_events
    WHERE job_id = ?
    ORDER BY event_id
    """,
    (job_id,),
).fetchall()

processing_count = connection.execute(
    """
    SELECT COUNT(*)
    FROM jobs
    WHERE state = 'processing'
    """
).fetchone()[0]

connection.close()

if job is None:
    raise SystemExit("FAIL: job disappeared from persistent storage.")

event_types = [
    str(event["event_type"])
    for event in events
]

assert job["state"] == "completed", dict(job)
assert job["attempts"] == 1, dict(job)
assert job["lifetime_attempts"] == 1, dict(job)
assert job["exit_code"] == 0, dict(job)
assert job["claimed_by"] is None, dict(job)
assert job["lease_token"] is None, dict(job)
assert job["process_group_id"] is None, dict(job)
assert processing_count == 0
assert event_types.count("completed") == 1
assert "recovery_claimed" in event_types
assert "recovered" in event_types
assert recovery_seconds < 60

if not result_path.exists():
    raise SystemExit(
        "FAIL: recovered command did not create its result file."
    )

if result_path.read_text() != "recovered\n":
    raise SystemExit(
        "FAIL: recovered command produced an unexpected result."
    )

print()
print("Final job:", dict(job))
print("Events:", event_types)
print("Recovery time:", recovery_seconds, "seconds")
print("Processing jobs remaining:", processing_count)
print()
print("PASS: SIGKILL recovery completed successfully.")
PY

trap - EXIT

echo "Logs and isolated database preserved at:"
echo "$TEST_DIR"
