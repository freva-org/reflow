"""Fixtures the tests share; plain helpers are in tests/helpers.py."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from reflow.stores.sqlite import SqliteStore

from .helpers import new_store


@pytest.fixture
def store(tmp_path: Path) -> SqliteStore:
    """An empty, initialised SQLite store."""
    return new_store(tmp_path)


@pytest.fixture
def isolated_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """A cache folder of the test's own, and no grace period for late results."""
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    monkeypatch.setenv("REFLOW_RESULT_GRACE", "0")
    yield
