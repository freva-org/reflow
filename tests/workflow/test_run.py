"""Submitting runs, and the Run handle: status, cancel, retry."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Annotated
from unittest.mock import patch

import pytest

from reflow import (
    LocalExecutor,
    Param,
    Result,
    Run,
    RunDir,
    TaskState,
    Workflow,
)
from reflow.stores.sqlite import SqliteStore

from ..helpers import new_store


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


class TestSubmit:
    """Submitting a run, locally or to the scheduler."""

    @staticmethod
    def _make_wf() -> Workflow:
        wf = Workflow("submit_test")

        @wf.job()
        def prepare(
            start: Annotated[str, Param(help="Start")],
            run_dir: RunDir = RunDir(),
        ) -> list[str]:
            return []

        @wf.array_job()
        def convert(
            item: Annotated[str, Result(step="prepare")],
            bucket: Annotated[str, Param(help="B")],
        ) -> str:
            return item

        return wf

    def test_submit_returns_run(self, tmp_path: Path) -> None:
        os.environ["REFLOW_MODE"] = "dry-run"
        wf = self._make_wf()
        run = wf.submit(run_dir=tmp_path / "r", start="2025-01-01", bucket="b")
        assert isinstance(run, Run)
        assert run.run_id
        assert "submit_test" in run.run_id

    def test_submit_missing_required(self, tmp_path: Path) -> None:
        wf = self._make_wf()
        with pytest.raises(TypeError, match="missing required"):
            wf.submit(run_dir=tmp_path / "r", start="2025-01-01")

    def test_submit_local(self, tmp_path: Path) -> None:
        os.environ["REFLOW_MODE"] = "dry-run"
        wf = self._make_wf()
        run = wf.submit(
            run_dir=tmp_path / "r",
            start="2025-01-01",
            bucket="b",
            executor="local",
        )
        assert isinstance(run, Run)

    def test_run_status(self, tmp_path: Path) -> None:
        os.environ["REFLOW_MODE"] = "dry-run"
        wf = self._make_wf()
        run = wf.submit(run_dir=tmp_path / "r", start="2025-01-01", bucket="b")
        info = run.status(as_dict=True)
        assert "run" in info and "summary" in info

    def test_run_repr(self) -> None:
        wf = Workflow("test")
        with SqliteStore(Path("/tmp/fake.db")) as store:
            run = Run(workflow=wf, run_id="test-123", run_dir=Path("/tmp"), store=store)
            assert "test-123" in repr(run)

    def test_submit_with_force(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = Workflow("fw")

        @wf.job()
        def prepare(
            x: Annotated[str, Param(help="X")],
            run_dir: RunDir = RunDir(),
        ) -> list[str]:
            return []

        run = wf.submit(
            run_dir=tmp_path / "r",
            x="val",
            force=True,
        )
        params = run.store.get_run_parameters(run.run_id)
        assert params.get("__force__") is True

    def test_submit_with_force_tasks(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = Workflow("fw")

        @wf.job()
        def prepare(
            x: Annotated[str, Param(help="X")],
            run_dir: RunDir = RunDir(),
        ) -> list[str]:
            return []

        run = wf.submit(
            run_dir=tmp_path / "r",
            x="val",
            force_tasks=["prepare"],
        )
        params = run.store.get_run_parameters(run.run_id)
        assert "prepare" in params.get("__force_tasks__", [])


class TestRunHandle:
    """What a Run says and does."""

    def test_status_prints(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        wf = Workflow("w")

        @wf.job()
        def task(val: Annotated[str, Param(help="V")]) -> str:
            return val

        st = SqliteStore(str(tmp_path / "db.sqlite"))
        run = wf.run_local(run_dir=tmp_path / "r", val="hi", store=st)

        # status() without as_dict should print to stdout
        result = run.status()
        assert result is None
        out = capsys.readouterr().out
        assert run.run_id in out
        assert "SUCCESS" in out

    def test_status_with_task_filter(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        wf = Workflow("w")

        @wf.job()
        def a() -> str:
            return "ok"

        @wf.job()
        def b(x: Annotated[str, Result(step="a")]) -> str:
            return x

        st = SqliteStore(str(tmp_path / "db.sqlite"))
        run = wf.run_local(run_dir=tmp_path / "r", store=st)

        run.status(task="a")
        out = capsys.readouterr().out
        assert "a" in out

    def test_status_as_dict(self, tmp_path: Path) -> None:
        wf = Workflow("w")

        @wf.job()
        def task() -> str:
            return "ok"

        st = SqliteStore(str(tmp_path / "db.sqlite"))
        run = wf.run_local(run_dir=tmp_path / "r", store=st)
        info = run.status(as_dict=True)
        assert isinstance(info, dict)
        assert "run" in info
        assert "summary" in info

    def test_repr(self, tmp_path: Path) -> None:
        wf = Workflow("w")

        @wf.job()
        def task() -> str:
            return "ok"

        st = SqliteStore(str(tmp_path / "db.sqlite"))
        run = wf.run_local(run_dir=tmp_path / "r", store=st)

        r = repr(run)
        assert "Run(" in r
        assert run.run_id in r
        assert "w" in r

    def test_status_shows_error_text(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Errors flag causes error_text lines to appear in status output."""
        wf = Workflow("w")

        @wf.job()
        def task() -> str:
            raise RuntimeError("boom\n" * 20)  # > 15 lines to hit truncation

        st = SqliteStore(str(tmp_path / "db.sqlite"))
        run = wf.run_local(run_dir=tmp_path / "r", store=st, on_error="continue")

        run.status(errors=True)
        out = capsys.readouterr().out
        assert "FAILED" in out
        # Truncation line should appear when error > 15 lines
        assert "more lines" in out

    def test_status_topo_value_error_fallback(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """ValueError from _topological_order is caught; tasks sorted alphabetically."""
        wf = Workflow("w")

        @wf.job()
        def beta() -> str:
            return "ok"

        @wf.job()
        def alpha() -> str:
            return "ok"

        st = SqliteStore(str(tmp_path / "db.sqlite"))
        run = wf.run_local(run_dir=tmp_path / "r", store=st)

        with patch.object(wf, "_topological_order", side_effect=ValueError("cycle")):
            run.status()
        out = capsys.readouterr().out
        assert "alpha" in out or "beta" in out

    def test_cancel(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        wf = Workflow("w")

        @wf.job()
        def task() -> str:
            return "ok"

        st = new_store(tmp_path)
        run_id = "w-cancel-001"
        st.insert_run(run_id, "w", "u", {})
        st.insert_task_instance(
            run_id,
            "task",
            None,
            TaskState.RUNNING,
            {},
        )

        from reflow.run import Run

        run = Run(workflow=wf, run_id=run_id, run_dir=tmp_path, store=st)
        n = run.cancel(executor=LocalExecutor())

        out = capsys.readouterr().out
        assert "Cancelled" in out
        assert n == 1

    def test_retry(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = Workflow("w")

        @wf.job()
        def task(val: Annotated[str, Param(help="V")]) -> str:
            return val

        st = new_store(tmp_path)
        run_id = "w-retry-001"
        st.insert_run(run_id, "w", "u", {"val": "hi", "run_dir": str(tmp_path)})
        st.insert_task_spec(run_id, "task", False, {}, [])
        st.insert_task_instance(
            run_id,
            "task",
            None,
            TaskState.FAILED,
            {},
        )

        from reflow.run import Run

        run = Run(workflow=wf, run_id=run_id, run_dir=tmp_path, store=st)
        n = run.retry()

        out = capsys.readouterr().out
        assert "retry" in out.lower() or "Marked" in out
        assert n == 1

    def test_run_status_shows_failed(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        wf = _make_simple_wf()
        store = new_store(tmp_path)
        store.insert_run("r1", "test", "", {})
        iid = store.insert_task_instance("r1", "step_a", None, TaskState.SUBMITTED, {})
        store.update_task_failed(iid, "ValueError: oops")

        from reflow.run import Run

        run = Run(wf, "r1", tmp_path, store)
        run.status()
        out = capsys.readouterr().out
        assert "FAILED" in out

    def test_run_status_errors_flag(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        wf = _make_simple_wf()
        store = new_store(tmp_path)
        store.insert_run("r1", "test", "", {})
        iid = store.insert_task_instance("r1", "step_a", None, TaskState.SUBMITTED, {})
        store.update_task_failed(iid, "ValueError: oops")

        from reflow.run import Run

        run = Run(wf, "r1", tmp_path, store)
        run.status(errors=True)
        out = capsys.readouterr().out
        assert "ValueError: oops" in out

    def test_run_status_as_dict_has_failed_key(self, tmp_path: Path) -> None:
        wf = _make_simple_wf()
        store = new_store(tmp_path)
        store.insert_run("r1", "test", "", {})
        store.insert_task_instance("r1", "step_a", None, TaskState.SUCCESS, {})

        from reflow.run import Run

        run = Run(wf, "r1", tmp_path, store)
        info = run.status(as_dict=True)
        assert "failed_instances" in info
        assert info["failed_instances"] == []


class TestCancelAndStatus:
    """Cancelling runs and asking their status through the workflow."""

    def test_cancel_run(self, tmp_path: Path) -> None:
        wf = Workflow("w")

        @wf.job()
        def task() -> str:
            return "ok"

        st = new_store(tmp_path)
        run_id = "w-cr-001"
        st.insert_run(run_id, "w", "u", {})
        st.insert_task_instance(
            run_id,
            "task",
            None,
            TaskState.SUBMITTED,
            {},
        )

        n = wf.cancel_run(run_id, st, executor=LocalExecutor())
        assert n == 1
        assert st.get_task_instance(run_id, "task", None)["state"] == "CANCELLED"

    def test_run_status_unknown(self, tmp_path: Path) -> None:
        wf = Workflow("w")

        @wf.job()
        def task() -> str:
            return "ok"

        st = new_store(tmp_path)

        with pytest.raises(KeyError, match="Unknown run_id"):
            wf.run_status("nonexistent", st)

    def test_describe_typed(self, tmp_path: Path) -> None:
        wf = Workflow("w")

        @wf.job()
        def step_a(x: Annotated[str, Param(help="X")]) -> list[str]:
            return []

        @wf.array_job()
        def step_b(item: Annotated[str, Result(step="step_a")]) -> str:
            return item

        desc = wf.describe_typed()
        assert desc.name == "w"
        assert len(desc.tasks) == 2

    def test_describe_json(self, tmp_path: Path) -> None:
        wf = Workflow("w")

        @wf.job()
        def step_a(x: Annotated[str, Param(help="X")]) -> str:
            return "ok"

        d = wf.describe()
        assert d["name"] == "w"
        # Should be JSON-serializable
        json.dumps(d)

    def test_cancel_run_calls_executor_cancel(self, tmp_path: Path) -> None:
        """cancel_run calls executor.cancel for instances with a job_id."""
        from unittest.mock import MagicMock

        from reflow import Workflow
        from reflow.stores.sqlite import SqliteStore

        wf = Workflow("wf")

        @wf.job()
        def task(x: Annotated[str, Param(help="X")]) -> str:
            return x

        with SqliteStore(str(tmp_path / "db.sqlite")) as st:
            # submit_run creates a PENDING instance; mark it RUNNING with a job_id
            run_id = wf.submit_run(
                run_dir=tmp_path / "r", store=st, parameters={"x": "v"}
            )
            row = st.get_task_instance(run_id, "task", None)
            iid = int(row["id"])
            st.update_task_running(iid)
            st.conn.execute(
                "UPDATE task_instances SET job_id = 'fake-job-42' WHERE id = ?",
                (iid,),
            )
            st.conn.commit()

            mock_exc = MagicMock()
            wf.cancel_run(run_id, st, executor=mock_exc)
            mock_exc.cancel_many.assert_called_once_with(["fake-job-42"])

    def test_cancel_multiple_runs(self, tmp_path: Path) -> None:
        wf = _make_simple_wf()
        store = new_store(tmp_path)
        store.insert_run("r1", "test", "", {})
        store.insert_run("r2", "test", "", {})
        store.insert_task_instance("r1", "step_a", None, TaskState.SUBMITTED, {})
        store.insert_task_instance("r2", "step_a", None, TaskState.SUBMITTED, {})

        with patch.object(LocalExecutor, "cancel"):
            n = wf.cancel_runs(["r1", "r2"], store)
        assert n == 2
        r1 = store.get_run("r1")
        r2 = store.get_run("r2")
        assert r1["status"] == "CANCELLED"
        assert r2["status"] == "CANCELLED"

    def test_cancel_runs_empty_list(self, tmp_path: Path) -> None:
        wf = _make_simple_wf()
        store = new_store(tmp_path)
        n = wf.cancel_runs([], store)
        assert n == 0

    def test_cancel_runs_with_task_filter(self, tmp_path: Path) -> None:
        wf = _make_simple_wf()
        store = new_store(tmp_path)
        store.insert_run("r1", "test", "", {})
        store.insert_task_instance("r1", "step_a", None, TaskState.SUBMITTED, {})

        with patch.object(LocalExecutor, "cancel"):
            n = wf.cancel_runs(["r1"], store, task_name="step_a")
        assert n == 1
        # Run status should NOT be set to CANCELLED when task_name is given
        r1 = store.get_run("r1")
        assert r1["status"] == "RUNNING"

    def test_failed_instances_key_present(self, tmp_path: Path) -> None:
        wf = _make_simple_wf()
        store = new_store(tmp_path)
        store.insert_run("r1", "test", "", {})
        store.insert_task_instance("r1", "step_a", None, TaskState.SUCCESS, {})
        info = wf.run_status("r1", store)
        assert "failed_instances" in info
        assert info["failed_instances"] == []

    def test_failed_instances_populated(self, tmp_path: Path) -> None:
        wf = _make_array_wf()
        store = new_store(tmp_path)
        store.insert_run("r1", "arraywf", "", {})
        # 3 succeed, 2 fail
        for i in range(3):
            iid = store.insert_task_instance(
                "r1", "consume", i, TaskState.SUBMITTED, {}
            )
            store.update_task_success(iid, f"out_{i}")
        for i in range(3, 5):
            iid = store.insert_task_instance(
                "r1", "consume", i, TaskState.SUBMITTED, {}
            )
            store.update_task_failed(iid, f"Error in element {i}")

        info = wf.run_status("r1", store)
        failed = info["failed_instances"]
        assert len(failed) == 2
        assert all(f["state"] == "FAILED" for f in failed)
        indices = {f["array_index"] for f in failed}
        assert indices == {3, 4}
        assert "Error in element 3" in failed[0]["error_text"]

    def test_failed_instances_include_error_text(self, tmp_path: Path) -> None:
        wf = _make_simple_wf()
        store = new_store(tmp_path)
        store.insert_run("r1", "test", "", {})
        iid = store.insert_task_instance("r1", "step_a", None, TaskState.SUBMITTED, {})
        traceback = "Traceback (most recent call last):\n  File ...\nValueError: bad"
        store.update_task_failed(iid, traceback)
        info = wf.run_status("r1", store)
        assert len(info["failed_instances"]) == 1
        assert "ValueError: bad" in info["failed_instances"][0]["error_text"]
