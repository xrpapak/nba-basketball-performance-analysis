"""Shared fixtures: one built database per test session."""

from __future__ import annotations

import duckdb
import pytest

from src.build_db import build
from src.config import DB_PATH


@pytest.fixture(scope="session")
def con() -> duckdb.DuckDBPyConnection:
    """Build the database once, then hand out a read-only connection."""
    build()
    connection = duckdb.connect(str(DB_PATH), read_only=True)
    yield connection
    connection.close()
