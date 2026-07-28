

### Configuration changes and existing jobs

`max-retries` and `backoff-base` are copied into each job when the
job is enqueued. Later configuration changes affect only newly enqueued
jobs. This makes the retry policy deterministic and prevents an operator
from unintentionally changing the lifecycle of jobs that are already in
progress.

### DLQ retry attempt handling

`queuectl dlq retry <id>` resets the current retry-cycle `attempts` value
to zero, but preserves `lifetime_attempts`. Resetting the cycle gives an
operator-requested retry the complete configured attempt budget, while
preserving the historical number of command executions for auditing.
