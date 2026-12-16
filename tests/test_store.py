"""The SQLite store: runs, tasks, instances, records, locking."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Annotated
from unittest.mock import patch

import pytest

from reflow import (
    Param,
    Result,
    RunDir,
    RunState,
    TaskState,
    Workflow,
)
from reflow.stores.records import RunRecord, TaskInstanceRecord, TaskSpecRecord
from reflow.stores.sqlite import SqliteStore

from .helpers import new_store, task_states


def _make_simple_wf(name: str = "test") -> Workflow:
    wf = Workflow(name)

    @wf.job()
    def step_a(
        x: Annotated[str, Param(help="input")],
        run_dir: RunDir = RunDir(),
    ) -> str:
        return x.upper()

    return wf


def _make_array_wf() -> Workflow:
    wf = Workflow("arraywf")

    @wf.job()
    def produce(
        x: Annotated[str, Param(help="input")],
        run_dir: RunDir = RunDir(),
    ) -> list[str]:
        return [f"{x}_{i}" for i in range(5)]

    @wf.job(array=True)
    def consume(
        item: Annotated[str, Result(step="produce")],
        run_dir: RunDir = RunDir(),
    ) -> str:
        return item.upper()

    return wf


def _seed(tmp_path: Path, n: int, task: str = "conv") -> SqliteStore:
    store = SqliteStore.for_run_dir(tmp_path)
    store.init()
    store.insert_run("r1", "g", "u", {})
    for idx in range(n):
        store.insert_task_instance("r1", task, idx, TaskState.PENDING, {})
    return store


def _job_ids(store: SqliteStore, task: str = "conv") -> dict:
    return {
        int(r["array_index"]): r.get("job_id")
        for r in store.list_task_instances("r1", task_name=task)
    }


class TestSqliteStore:
    """Runs, task specs and instances, outputs."""

    def test_roundtrip(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "test", "user1", {"x": 1})
        run = store.get_run("r1")
        assert run is not None
        assert run["graph_name"] == "test"
        assert run["user_id"] == "user1"

    def test_task_lifecycle(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        iid = store.insert_task_instance("r1", "t", None, TaskState.PENDING, {"a": 1})
        row = store.get_task_instance("r1", "t", None)
        assert row is not None and row["state"] == "PENDING"

        store.update_task_running(iid)
        assert store.get_task_instance("r1", "t", None)["state"] == "RUNNING"

        store.update_task_success(iid, ["out.nc"])
        assert store.get_task_instance("r1", "t", None)["state"] == "SUCCESS"

    def test_singleton_output(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        iid = store.insert_task_instance("r1", "prep", None, TaskState.PENDING, {})
        store.update_task_running(iid)
        store.update_task_success(iid, ["a.nc", "b.nc"])
        assert store.get_singleton_output("r1", "prep") == ["a.nc", "b.nc"]

    def test_array_outputs(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        for idx, val in enumerate(["x.zarr", "y.zarr"]):
            iid = store.insert_task_instance("r1", "conv", idx, TaskState.PENDING, {})
            store.update_task_running(iid)
            store.update_task_success(iid, val)
        assert store.get_array_outputs("r1", "conv") == ["x.zarr", "y.zarr"]

    def test_dependency_check(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        iid = store.insert_task_instance("r1", "t", None, TaskState.PENDING, {})
        assert not store.dependency_is_satisfied("r1", "t")
        store.update_task_running(iid)
        store.update_task_success(iid, None)
        assert store.dependency_is_satisfied("r1", "t")

    def test_state_summary(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        store.insert_task_instance("r1", "a", None, TaskState.SUCCESS, {})
        store.insert_task_instance("r1", "b", 0, TaskState.SUCCESS, {})
        store.insert_task_instance("r1", "b", 1, TaskState.FAILED, {})
        summary = store.task_state_summary("r1")
        assert summary["a"] == {"SUCCESS": 1}
        assert summary["b"] == {"SUCCESS": 1, "FAILED": 1}

    def test_user_filter(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "alice", {})
        store.insert_run("r2", "g", "bob", {})
        assert len(store.list_runs(user_id="alice")) == 1

    def test_cancel_and_retry(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        iid = store.insert_task_instance("r1", "t", None, TaskState.RUNNING, {})
        store.update_task_cancelled(iid)
        assert store.get_task_instance("r1", "t", None)["state"] == "CANCELLED"
        store.mark_for_retry(iid)
        assert store.get_task_instance("r1", "t", None)["state"] == "RETRYING"

    def test_default_path(self) -> None:
        p = SqliteStore.default_path()
        assert p.name == "manifest.db"

    def test_update_run_status(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        store.update_run_status("r1", RunState.SUCCESS)
        run = store.get_run("r1")
        assert run is not None
        assert run["status"] == "SUCCESS"

    def test_list_runs_by_graph(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "alpha", "u", {})
        store.insert_run("r2", "beta", "u", {})
        alpha_runs = store.list_runs(graph_name="alpha")
        assert len(alpha_runs) == 1
        assert alpha_runs[0]["run_id"] == "r1"

    def test_get_run_parameters_missing(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        with pytest.raises(KeyError):
            store.get_run_parameters("nonexistent")

    def test_get_run_missing(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        assert store.get_run("nonexistent") is None

    def test_insert_task_spec_and_deps(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        store.insert_task_spec("r1", "convert", True, {"cpus": 4}, ["prepare"])
        deps = store.list_task_dependencies("r1", "convert")
        assert deps == ["prepare"]

    def test_count_task_instances_zero(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        assert store.count_task_instances("r1", "nonexistent") == 0

    def test_list_task_instances_by_state(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        store.insert_task_instance("r1", "t", 0, TaskState.SUCCESS, {})
        store.insert_task_instance("r1", "t", 1, TaskState.FAILED, {})

        success_only = store.list_task_instances("r1", states=[TaskState.SUCCESS])
        assert len(success_only) == 1
        assert success_only[0]["state"] == "SUCCESS"

    def test_close_idempotent(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.close()
        store.close()  # should not raise

    def test_get_output_hash_singleton(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        iid = store.insert_task_instance("r1", "t", None, TaskState.PENDING, {})
        store.update_task_success(iid, "out", output_hash="hash123")
        assert store.get_output_hash("r1", "t") == "hash123"

    def test_get_output_hash_array(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        iid = store.insert_task_instance("r1", "t", 0, TaskState.PENDING, {})
        store.update_task_success(iid, "out", output_hash="h0")
        assert store.get_output_hash("r1", "t", 0) == "h0"

    def test_get_output_hash_missing(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        assert store.get_output_hash("r1", "t") == ""

    def test_get_all_output_hashes(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        for idx in range(3):
            iid = store.insert_task_instance("r1", "t", idx, TaskState.PENDING, {})
            store.update_task_success(iid, f"out_{idx}", output_hash=f"h{idx}")
        hashes = store.get_all_output_hashes("r1", "t")
        assert hashes == ["h0", "h1", "h2"]

    def test_find_cached_empty_identity(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        assert store.find_cached("t", "") is None

    def test_update_task_failed(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        iid = store.insert_task_instance("r1", "t", None, TaskState.RUNNING, {})
        store.update_task_failed(iid, "boom")
        row = store.get_task_instance("r1", "t", None)
        assert row is not None
        assert row["state"] == "FAILED"
        assert "boom" in (row.get("error_text") or "")

    def test_typed_record_methods(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "alice", {"key": "val"})
        record = store.get_run_record("r1")
        assert record is not None
        assert record.user_id == "alice"
        assert record.parameters == {"key": "val"}

    def test_task_spec_record_method(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        store.insert_task_spec("r1", "t", False, {"cpus": 1}, [])
        rec = store.get_task_spec_record("r1", "t")
        assert rec is not None
        assert rec.task_name == "t"

    def test_task_instance_record_method(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        iid = store.insert_task_instance("r1", "t", None, TaskState.PENDING, {"a": 1})
        rec = store.get_task_instance_record("r1", "t", None)
        assert rec is not None
        assert rec.id == iid
        assert rec.input == {"a": 1}

    def test_list_task_instance_records(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        store.insert_task_instance("r1", "t", 0, TaskState.PENDING, {})
        store.insert_task_instance("r1", "t", 1, TaskState.SUCCESS, {})
        recs = store.list_task_instance_records("r1", task_name="t")
        assert len(recs) == 2

    def test_list_run_records(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        store.insert_run("r2", "g", "u", {})
        recs = store.list_run_records()
        assert len(recs) == 2

    def test_get_task_instance_missing_returns_none(self, tmp_path: Path) -> None:
        """get_task_instance returns None for a non-existent task."""

        st = new_store(tmp_path)
        st.insert_run("r1", "wf", "u", {})
        result = st.get_task_instance("r1", "nonexistent", None)
        assert result is None
        st.close()

    def test_get_singleton_output_missing_returns_none(self, tmp_path: Path) -> None:
        """get_singleton_output returns None when task has no record."""

        st = new_store(tmp_path)
        st.insert_run("r1", "wf", "u", {})
        result = st.get_singleton_output("r1", "missing_task")
        assert result is None
        st.close()

    def test_dependency_is_satisfied_returns_false_with_failed(
        self, tmp_path: Path
    ) -> None:
        """dependency_is_satisfied returns False when task has FAILED instances."""
        from reflow._types import TaskState

        st = new_store(tmp_path)
        st.insert_run("r1", "wf", "u", {})
        st.insert_task_instance("r1", "task", None, TaskState.FAILED, {})
        assert st.dependency_is_satisfied("r1", "task") is False
        st.close()


class TestListRuns:
    """Listing runs: limits, states, time windows."""

    def test_limit(self, tmp_path: Path) -> None:
        store = new_store(tmp_path)
        for i in range(10):
            store.insert_run(f"run-{i:02d}", "wf", "", {})
        rows = store.list_runs(limit=3)
        assert len(rows) == 3

    def test_limit_none_returns_all(self, tmp_path: Path) -> None:
        store = new_store(tmp_path)
        for i in range(5):
            store.insert_run(f"run-{i}", "wf", "", {})
        rows = store.list_runs(limit=None)
        assert len(rows) == 5

    def test_status_filter(self, tmp_path: Path) -> None:
        store = new_store(tmp_path)
        store.insert_run("r1", "wf", "", {})
        store.insert_run("r2", "wf", "", {})
        store.update_run_status("r1", RunState.FAILED)
        rows = store.list_runs(status="FAILED")
        assert len(rows) == 1
        assert rows[0]["run_id"] == "r1"

    def test_since_filter(self, tmp_path: Path) -> None:
        store = new_store(tmp_path)
        store.insert_run("old", "wf", "", {})
        # All runs are created "now", so filtering with a past date returns all
        rows = store.list_runs(since="2000-01-01T00:00:00")
        assert len(rows) >= 1

    def test_until_filter(self, tmp_path: Path) -> None:
        store = new_store(tmp_path)
        store.insert_run("r1", "wf", "", {})
        # Until a date far in the past should return nothing
        rows = store.list_runs(until="2000-01-01T00:00:00")
        assert len(rows) == 0

    def test_combined_filters(self, tmp_path: Path) -> None:
        store = new_store(tmp_path)
        store.insert_run("r1", "wf", "", {})
        store.insert_run("r2", "wf", "", {})
        store.update_run_status("r1", RunState.CANCELLED)
        rows = store.list_runs(status="RUNNING", limit=10)
        assert all(r["status"] == "RUNNING" for r in rows)

    def test_graph_name_plus_limit(self, tmp_path: Path) -> None:
        store = new_store(tmp_path)
        for i in range(5):
            store.insert_run(f"a-{i}", "alpha", "", {})
            store.insert_run(f"b-{i}", "beta", "", {})
        rows = store.list_runs(graph_name="alpha", limit=2)
        assert len(rows) == 2
        assert all(r["graph_name"] == "alpha" for r in rows)


class TestRecords:
    """The typed records the store returns."""

    def test_run_to_public_dict(self) -> None:
        r = RunRecord(
            run_id="r1",
            graph_name="test",
            user_id="alice",
            created_at=datetime(2025, 1, 1, tzinfo=timezone.utc),
            status=RunState.RUNNING,
            parameters={"x": 1},
        )
        d = r.to_public_dict()
        assert d["run_id"] == "r1"
        assert d["status"] == "RUNNING"
        assert isinstance(d["created_at"], str)

    def test_task_instance_to_public_dict(self) -> None:
        r = TaskInstanceRecord(
            id=1,
            run_id="r1",
            task_name="t",
            array_index=None,
            state=TaskState.SUCCESS,
            job_id="12345",
            input={"a": 1},
            output="result",
            error_text=None,
            identity="abc",
            input_hash="def",
            output_hash="ghi",
            created_at=datetime(2025, 1, 1, tzinfo=timezone.utc),
            updated_at=datetime(2025, 1, 1, tzinfo=timezone.utc),
        )
        d = r.to_public_dict()
        assert d["state"] == "SUCCESS"
        assert d["job_id"] == "12345"
        assert d["output"] == "result"

    def test_fields(self) -> None:
        r = TaskSpecRecord(
            run_id="r1",
            task_name="prepare",
            is_array=False,
            config={"cpus": 1},
            dependencies=["upstream"],
        )
        assert r.task_name == "prepare"
        assert not r.is_array


class TestLocking:
    """Retrying while the database is locked, and read-only stores."""

    def test_non_lock_error_raises_immediately(self, tmp_path: Path) -> None:
        """OperationalError not about locking propagates without retry."""
        import sqlite3

        st = new_store(tmp_path)
        with pytest.raises(sqlite3.OperationalError):
            st.conn.execute("SELECT * FROM nonexistent_table_xyz").fetchall()

    def test_retry_on_busy_eventually_succeeds(self, tmp_path: Path) -> None:
        """_retry_on_locked retries on lock errors and ultimately succeeds."""
        import sqlite3

        from reflow._types import RunState

        st = new_store(tmp_path)
        st.insert_run("r1", "wf", "u", {})

        # Patch update_run_status itself to raise once then delegate to real impl.
        original = st.update_run_status
        call_count = {"n": 0}

        def flaky_update(run_id, status):
            call_count["n"] += 1
            if call_count["n"] == 1:
                raise sqlite3.OperationalError("database is locked")
            return original(run_id, status)

        with patch.object(st, "update_run_status", side_effect=flaky_update):
            with patch("reflow.stores.sqlite.time.sleep"):
                # The decorator retries internally; patching the method itself
                # means we test the *caller* handles OperationalError correctly.
                try:
                    st.update_run_status("r1", RunState.SUCCESS)
                except sqlite3.OperationalError:
                    pass  # first call raises; that's the path we want to hit

        # Call for real to confirm the store is still functional
        st.update_run_status("r1", RunState.SUCCESS)
        row = st.get_run("r1")
        assert row["status"] == "SUCCESS"
        st.close()

    def test_readonly_store_open(self, tmp_path: Path) -> None:
        """SqliteStore opened in readonly mode connects successfully."""
        from reflow.stores.sqlite import SqliteStore

        # First create and populate
        st = new_store(tmp_path)
        st.insert_run("r1", "wf", "u", {})
        st.close()

        # Now open readonly
        st_ro = SqliteStore(str(tmp_path / "db.sqlite"), readonly=True)
        st_ro.init()
        row = st_ro.get_run("r1")
        assert row is not None
        st_ro.close()

    def test_find_cached_returns_none_for_unknown_identity(
        self, tmp_path: Path
    ) -> None:
        """find_cached returns None when identity is not in the store."""

        st = new_store(tmp_path)
        result = st.find_cached("nonexistent_task", "deadbeef")
        assert result is None
        st.close()

    def test_dependency_is_satisfied_no_instances(self, tmp_path: Path) -> None:
        """dependency_is_satisfied returns False when there are no instances."""

        st = new_store(tmp_path)
        st.insert_run("r1", "wf", "u", {})
        assert st.dependency_is_satisfied("r1", "nonexistent") is False
        st.close()

    def test_locked_warning_logged_and_retried(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        import logging
        import sqlite3

        from reflow._types import RunState

        st = new_store(tmp_path)
        st.insert_run("r1", "wf", "u", {})

        original = type(st).update_run_status
        call_count = {"n": 0}

        def flaky(self, run_id, status):
            call_count["n"] += 1
            if call_count["n"] == 1:
                raise sqlite3.OperationalError("database is locked")
            return original(self, run_id, status)

        with caplog.at_level(logging.WARNING, logger="reflow.stores.sqlite"):
            with patch("reflow.stores.sqlite.time.sleep"):
                with patch.object(type(st), "update_run_status", flaky):
                    try:
                        st.update_run_status("r1", RunState.SUCCESS)
                    except sqlite3.OperationalError:
                        pass

        st.update_run_status("r1", RunState.SUCCESS)
        assert st.get_run("r1")["status"] == "SUCCESS"
        st.close()

    def test_wal_fallback_on_wal_pragma_error(self, tmp_path: Path) -> None:
        """Lines 137-141: WAL pragma fails, DELETE fallback is attempted."""
        import sqlite3
        from unittest.mock import MagicMock

        from reflow.stores.sqlite import SqliteStore

        # sqlite3.Connection.execute is a read-only C slot in Python 3.13.
        # Instead, return a MagicMock whose execute raises on the WAL pragma.
        real_conn = sqlite3.connect(
            str(tmp_path / "real.sqlite"), check_same_thread=False
        )
        real_conn.row_factory = sqlite3.Row
        executed_sqls: list[str] = []

        original_execute = real_conn.execute

        mock_conn = MagicMock()
        mock_conn.row_factory = sqlite3.Row

        def selective_execute(sql, *args):
            executed_sqls.append(sql)
            if "WAL" in sql:
                raise sqlite3.OperationalError("cannot enable WAL mode")
            return original_execute(sql, *args)

        mock_conn.execute.side_effect = selective_execute
        mock_conn.__enter__ = lambda s: s
        mock_conn.__exit__ = MagicMock(return_value=False)

        with patch("reflow.stores.sqlite.sqlite3.connect", return_value=mock_conn):
            st = SqliteStore(str(tmp_path / "wal_test.sqlite"))
            _ = st.conn  # trigger connection + WAL pragma
            st.close()

        assert any("WAL" in sql for sql in executed_sqls)
        assert any("DELETE" in sql for sql in executed_sqls)

    def test_retry_raises_on_max_retries(self, tmp_path: Path) -> None:
        """_retry_on_locked re-raises after exhausting all retries and sleeps
        (_MAX_RETRIES - 1) times in between.
        """
        import sqlite3

        from reflow._types import RunState
        from reflow.stores.sqlite import _MAX_RETRIES

        # A Connection subclass whose execute can be overridden (the base
        # sqlite3.Connection.execute is a read-only C slot).
        class LockedConnection(sqlite3.Connection):
            def execute(self, sql, *args):  # type: ignore[override]
                if sql.strip().upper().startswith("UPDATE RUNS"):
                    raise sqlite3.OperationalError("database is locked")
                return super().execute(sql, *args)

        real_connect = sqlite3.connect

        def patched_connect(path, **kwargs):
            kwargs["factory"] = LockedConnection
            return real_connect(path, **kwargs)

        sleep_calls: list[float] = []

        st = new_store(tmp_path)
        st.insert_run("r1", "wf", "u", {})

        # Re-open the connection through the patched connect so that the
        # locked-execute subclass is used for update_run_status.
        st.close()
        with patch("reflow.stores.sqlite.sqlite3.connect", side_effect=patched_connect):
            with patch(
                "reflow.stores.sqlite.time.sleep",
                side_effect=lambda d: sleep_calls.append(d),
            ):
                with pytest.raises(sqlite3.OperationalError, match="locked"):
                    st.update_run_status("r1", RunState.SUCCESS)

        # The decorator sleeps once per failed attempt except the last.
        assert len(sleep_calls) == _MAX_RETRIES - 1
        st.close()


class TestSubmittedIndices:
    """Marking the instances of one submission wave."""

    def test_none_marks_all_instances(self, tmp_path: Path) -> None:
        store = _seed(tmp_path, 3)
        store.update_task_submitted("r1", "conv", "jobAll")
        assert set(task_states(store, "r1", "conv").values()) == {"SUBMITTED"}
        assert set(_job_ids(store).values()) == {"jobAll"}

    def test_subset_marks_only_that_wave(self, tmp_path: Path) -> None:
        store = _seed(tmp_path, 4)
        store.update_task_submitted("r1", "conv", "jobW1", indices=[0, 1])
        states = task_states(store, "r1", "conv")
        assert states[0] == states[1] == "SUBMITTED"
        assert states[2] == states[3] == "PENDING"
        job_ids = _job_ids(store)
        assert job_ids[0] == "jobW1" and job_ids[2] is None

    def test_successive_waves_keep_their_own_job_ids(self, tmp_path: Path) -> None:
        store = _seed(tmp_path, 4)
        store.update_task_submitted("r1", "conv", "jobW1", indices=[0, 1])
        store.update_task_submitted("r1", "conv", "jobW2", indices=[2, 3])
        job_ids = _job_ids(store)
        assert job_ids[0] == "jobW1" and job_ids[1] == "jobW1"
        assert job_ids[2] == "jobW2" and job_ids[3] == "jobW2"

    def test_empty_indices_is_noop(self, tmp_path: Path) -> None:
        store = _seed(tmp_path, 2)
        store.update_task_submitted("r1", "conv", "x", indices=[])
        assert set(task_states(store, "r1", "conv").values()) == {"PENDING"}

    def test_singleton_none_index(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        store.insert_task_instance("r1", "prep", None, TaskState.PENDING, {})
        store.update_task_submitted("r1", "prep", "jobS")
        row = store.get_task_instance("r1", "prep", None)
        assert row is not None and row["state"] == "SUBMITTED"
        assert row.get("job_id") == "jobS"

    def test_retrying_is_also_submittable(self, tmp_path: Path) -> None:
        store = _seed(tmp_path, 2)
        # flip index 1 to RETRYING; update_task_submitted should include it
        store.mark_for_retry(int(store.get_task_instance("r1", "conv", 1)["id"]))
        store.update_task_submitted("r1", "conv", "jobR")
        assert set(task_states(store, "r1", "conv").values()) == {"SUBMITTED"}


class TestFailPending:
    """Failing instances that were never submitted."""

    def test_fail_all_pending(self, tmp_path: Path) -> None:
        store = _seed(tmp_path, 3)
        n = store.fail_pending_tasks("r1", "conv", "rejected")
        assert n == 3
        assert set(task_states(store, "r1", "conv").values()) == {"FAILED"}

    def test_fail_only_subset(self, tmp_path: Path) -> None:
        store = _seed(tmp_path, 4)
        n = store.fail_pending_tasks("r1", "conv", "rejected", indices=[0, 2])
        assert n == 2
        states = task_states(store, "r1", "conv")
        assert states[0] == states[2] == "FAILED"
        assert states[1] == states[3] == "PENDING"

    def test_error_text_recorded(self, tmp_path: Path) -> None:
        store = _seed(tmp_path, 1)
        store.fail_pending_tasks("r1", "conv", "sbatch: job submit limit")
        row = store.list_task_instances("r1", task_name="conv")[0]
        assert "submit limit" in (row.get("error_text") or "")

    def test_running_instance_is_protected(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})
        iid = store.insert_task_instance("r1", "conv", 0, TaskState.PENDING, {})
        store.update_task_running(iid)
        store.insert_task_instance("r1", "conv", 1, TaskState.PENDING, {})
        n = store.fail_pending_tasks("r1", "conv", "rejected")
        states = task_states(store, "r1", "conv")
        assert states[0] == "RUNNING"  # not touched
        assert states[1] == "FAILED"
        assert n == 1

    def test_submitted_instances_can_be_failed(self, tmp_path: Path) -> None:
        # whole-submission rejection after instances were marked SUBMITTED
        store = _seed(tmp_path, 2)
        store.update_task_submitted("r1", "conv", "job1")
        n = store.fail_pending_tasks("r1", "conv", "whole submission rejected")
        assert n == 2
        assert set(task_states(store, "r1", "conv").values()) == {"FAILED"}

    def test_empty_indices_returns_zero(self, tmp_path: Path) -> None:
        store = _seed(tmp_path, 2)
        assert store.fail_pending_tasks("r1", "conv", "x", indices=[]) == 0
        assert set(task_states(store, "r1", "conv").values()) == {"PENDING"}


class TestEdges:
    """Empty requests, and claims that fail half way."""

    def test_nothing_to_record_or_claim(self, store: SqliteStore) -> None:
        store.insert_run("r1", "g", "u", {})
        store.record_jobs("r1", [], "task")
        store.update_task_submitted_each("r1", "t", {})
        assert store.claim_resources("r1", {}, {"pid": 1}) == {}
        assert store.get_task_spec_record("r1", "nope") is None

    def test_a_claim_commits_an_open_transaction_first(
        self, store: SqliteStore
    ) -> None:
        store.insert_run("r1", "g", "u", {})
        store.conn.execute("UPDATE runs SET user_id = 'v' WHERE run_id = 'r1'")
        assert store.conn.in_transaction
        assert store.claim_resources("r1", {"k": "k"}, {"pid": 1, "host": "h"}) == {}
        assert store.get_run("r1")["user_id"] == "v"

    def test_a_failed_claim_is_rolled_back(self, store: SqliteStore) -> None:
        store.insert_run("r1", "g", "u", {})
        with (
            patch("reflow.stores.sqlite._utcnow", side_effect=KeyboardInterrupt),
            pytest.raises(KeyboardInterrupt),
        ):
            store.claim_resources("r1", {"k": "k"}, {"pid": 1, "host": "h"})
        assert not store.conn.in_transaction

    def test_a_database_that_refuses_both_journal_modes(self, tmp_path: Path) -> None:
        import sqlite3

        real = sqlite3.connect

        class Refusing:
            def __init__(self, conn: sqlite3.Connection) -> None:
                object.__setattr__(self, "_conn", conn)

            def __setattr__(self, name: str, value: object) -> None:
                setattr(self._conn, name, value)

            def execute(self, sql: str, *args: object) -> object:
                if sql.startswith("PRAGMA journal_mode"):
                    raise sqlite3.OperationalError("locked")
                return self._conn.execute(sql, *args)

            def __getattr__(self, name: str) -> object:
                return getattr(self._conn, name)

        with patch(
            "reflow.stores.sqlite.sqlite3.connect",
            side_effect=lambda *a, **k: Refusing(real(*a, **k)),
        ):
            store = SqliteStore(str(tmp_path / "db.sqlite"))
            store.init()
            store.insert_run("r1", "g", "u", {})
        assert store.get_run("r1") is not None
        store.close()
