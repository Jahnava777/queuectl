# QueueCTL

QueueCTL is a persistent, crash-resilient command-line background job queue.

## Current development milestone

The project currently provides:

- Installable `queuectl` command
- Required CLI command structure
- Python package configuration
- Initial CLI parser tests

## Development setup

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev]"
queuectl --help
queuectl --version
pytest

## 8. Create the initial `DECISIONS.md`

```bash
cat > DECISIONS.md <<'EOF'
# QueueCTL Engineering Decisions

This document records the architectural decisions and trade-offs made while
implementing QueueCTL.

## Current decisions

### Programming language

Python 3.12 is used because it provides strong standard-library support for
SQLite, operating-system processes, signals, subprocess execution, JSON, and
command-line interfaces.

### Persistence direction

SQLite is planned as the persistent storage engine. The final implementation
will use explicit transactions and database-level concurrency controls rather
than relying on in-memory locks.

### CLI design

The CLI command names and argument structure follow the assignment interface
contract exactly. Additional features must not modify the required command
behaviour or JSON output.
