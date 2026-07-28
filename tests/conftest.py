"""Shared pytest fixtures for QueueCTL."""

from __future__ import annotations

from pathlib import Path

import pytest


@pytest.fixture
def isolated_database(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Path:
    """Route operations to a temporary database."""
    database_path = tmp_path / "queuectl-test.db"

    monkeypatch.setenv(
        "QUEUECTL_DB",
        str(database_path),
    )

    return database_path
