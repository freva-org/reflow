"""The command line: parsing, commands, run selection, DAG output."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated, Literal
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
from reflow.cli import build_parser, parse_args, run_command
from reflow.stores.sqlite import SqliteStore

from .helpers import new_store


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


class TestParser:
    """Building and parsing the command line."""

    @staticmethod
    def _make_wf() -> Workflow:
        wf = Workflow("cli_test")

        @wf.job()
        def prepare(
            start: Annotated[str, Param(help="Start")],
            model: Annotated[Literal["era5", "icon"], Param(help="Model")] = "era5",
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

    def test_parser_builds(self) -> None:

        assert build_parser(self._make_wf()).prog == "cli_test"

    def test_submit_parses(self) -> None:

        args = build_parser(self._make_wf()).parse_args(
            [
                "submit",
                "--run-dir",
                "/tmp",
                "--start",
                "2025-01-01",
                "--bucket",
                "b",
                "--model",
                "icon",
            ]
        )
        assert args.start == "2025-01-01"
        assert args.model == "icon"

    def test_literal_choices_enforced(self) -> None:

        with pytest.raises(SystemExit):
            build_parser(self._make_wf()).parse_args(
                [
                    "submit",
                    "--run-dir",
                    "/tmp",
                    "--start",
                    "x",
                    "--bucket",
                    "b",
                    "--model",
                    "invalid",
                ]
            )

    def test_hidden_commands(self) -> None:

        wf = self._make_wf()
        assert "dispatch" not in build_parser(wf).format_help()
        args = parse_args(wf, ["dispatch", "--run-id", "x", "--run-dir", "/tmp"])
        assert args._command == "dispatch"

    def test_describe_command(self) -> None:

        wf = self._make_wf()
        args = parse_args(wf, ["describe"])
        assert args._command == "describe"

    @staticmethod
    def _make_small_wf() -> Workflow:
        wf = Workflow("cli_ext")

        @wf.job()
        def task_a(
            x: Annotated[str, Param(help="X")],
            run_dir: RunDir = RunDir(),
        ) -> str:
            return "ok"

        return wf

    def test_dag_command(self, capsys: pytest.CaptureFixture[str]) -> None:

        wf = self._make_small_wf()
        args = parse_args(wf, ["dag"])
        rc = run_command(wf, args)
        assert rc == 0
        out = capsys.readouterr().out
        assert "task_a" in out

    def test_describe_prints_the_manifest(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:

        wf = self._make_small_wf()
        args = parse_args(wf, ["describe"])
        rc = run_command(wf, args)
        assert rc == 0
        out = capsys.readouterr().out
        manifest = json.loads(out)
        assert manifest["name"] == "cli_ext"

    def test_worker_parser_builds(self) -> None:

        wf = self._make_small_wf()
        args = parse_args(
            wf,
            [
                "worker",
                "--run-id",
                "r1",
                "--run-dir",
                "/tmp",
                "--task",
                "task_a",
            ],
        )
        assert args._command == "worker"
        assert args.task == "task_a"

    def test_worker_parser_with_index(self) -> None:

        wf = self._make_small_wf()
        args = parse_args(
            wf,
            [
                "worker",
                "--run-id",
                "r1",
                "--run-dir",
                "/tmp",
                "--task",
                "t",
                "--index",
                "3",
            ],
        )
        assert args.index == 3

    def test_dispatch_parser_with_verify(self) -> None:

        wf = self._make_small_wf()
        args = parse_args(
            wf,
            [
                "dispatch",
                "--run-id",
                "r1",
                "--run-dir",
                "/tmp",
                "--verify",
            ],
        )
        assert args.verify is True

    def test_main_version_flag(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        from reflow.cli import main

        monkeypatch.setattr("sys.argv", ["reflow", "--version"])
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 0
        assert capsys.readouterr().out.strip().startswith("reflow")

    def test_main_no_args_prints_message(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        from reflow.cli import main

        monkeypatch.setattr("sys.argv", ["reflow"])
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 1
        assert "not yet implemented" in capsys.readouterr().out

    def test_parse_args_defaults_to_sys_argv(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:

        from reflow import Workflow

        wf = Workflow("wf")

        @wf.job()
        def task(x: Annotated[str, Param(help="X")]) -> str:
            return x

        monkeypatch.setattr("sys.argv", ["wf", "dag"])
        args = parse_args(wf, None)
        assert args._command == "dag"

    def test_workflow_cli_method(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:

        from reflow import Workflow

        wf = Workflow("wf")

        @wf.job()
        def task(x: Annotated[str, Param(help="X")]) -> str:
            return x

        rc = wf.cli(["dag"])
        out = capsys.readouterr().out
        assert rc == 0
        assert "task" in out or "wf" in out

    def test_arg_formatter_fallback(self) -> None:
        """When rich_argparse is unavailable the plain HelpFormatter is used."""
        import importlib
        import sys

        with patch.dict(sys.modules, {"rich_argparse": None}):
            import reflow.cli as cli_mod

            importlib.reload(cli_mod)
            assert cli_mod.ArgFormatter is not None
        importlib.reload(cli_mod)  # restore


class TestCommands:
    """submit, runs, status, cancel, retry, dispatch, worker."""

    @staticmethod
    def _make_wf() -> Workflow:
        wf = Workflow("cli_test")

        @wf.job()
        def task_a(
            x: Annotated[str, Param(help="X")],
            run_dir: RunDir = RunDir(),
        ) -> str:
            return "ok"

        return wf

    def test_runs_command(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:

        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = self._make_wf()
        # First submit so there's a run
        wf.submit(run_dir=tmp_path / "r", x="val")

        args = parse_args(wf, ["runs"])
        rc = run_command(wf, args)
        assert rc == 0

    def test_status_command(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:

        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = self._make_wf()
        run = wf.submit(run_dir=tmp_path / "r", x="val")

        args = parse_args(wf, ["status", run.run_id])
        rc = run_command(wf, args)
        assert rc == 0
        out = capsys.readouterr().out
        assert run.run_id in out

    def test_cancel_command(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:

        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = self._make_wf()
        run = wf.submit(run_dir=tmp_path / "r", x="val")

        args = parse_args(wf, ["cancel", run.run_id])
        rc = run_command(wf, args)
        assert rc == 0

    def test_submit_command(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:

        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = self._make_wf()

        args = parse_args(
            wf,
            ["submit", "--run-dir", str(tmp_path / "r"), "--x", "val"],
        )
        rc = run_command(wf, args)
        assert rc == 0
        out = capsys.readouterr().out
        assert "Created run" in out or "cli_test" in out

    def _wf(self) -> Workflow:

        from reflow import Workflow

        wf = Workflow("wf")

        @wf.job()
        def task(x: Annotated[str, Param(help="X")]) -> str:
            return x

        return wf

    def test_retry_command(self, tmp_path: Path) -> None:
        from reflow.cli import parse_args, run_command
        from reflow.executors.util import CommandResult
        from reflow.stores.sqlite import SqliteStore

        wf = self._wf()
        store_path = str(tmp_path / "db.sqlite")
        with SqliteStore(store_path) as st:
            run = wf.run_local(run_dir=tmp_path / "r", store=st, x="v")
            run_id = run.run_id
            row = st.get_task_instance(run_id, "task", None)
            st.update_task_failed(int(row["id"]), "simulated error")

        # retry calls _submit_dispatch → sbatch; mock run_cmd to avoid it
        fake_result = CommandResult(
            cmd=[], stdout="dry-run-job-1", stderr="", returncode=0
        )
        with patch("reflow.executors.slurm.run_cmd", return_value=fake_result):
            args = parse_args(wf, ["retry", run_id, "--store-path", store_path])
            rc = run_command(wf, args)
        assert rc == 0

    def test_dispatch_command(self, tmp_path: Path) -> None:
        from reflow.stores.sqlite import SqliteStore

        wf = self._wf()
        store_path = str(tmp_path / "db.sqlite")
        with SqliteStore(store_path) as st:
            run = wf.run_local(run_dir=tmp_path / "r", store=st, x="v")
            run_id = run.run_id

        # dispatch is a hidden command; uses --run-id, resolves run_dir from store
        args = parse_args(
            wf,
            [
                "dispatch",
                "--run-id",
                run_id,
                "--store-path",
                store_path,
            ],
        )
        rc = run_command(wf, args)
        assert rc == 0

    def test_worker_command(self, tmp_path: Path) -> None:
        from reflow.stores.sqlite import SqliteStore

        wf = self._wf()
        store_path = str(tmp_path / "db.sqlite")
        with SqliteStore(store_path) as st:
            run = wf.run_local(run_dir=tmp_path / "r", store=st, x="hi")
            run_id = run.run_id

        args = parse_args(
            wf,
            [
                "worker",
                "--run-id",
                run_id,
                "--run-dir",
                str(tmp_path / "r"),
                "--task",
                "task",
                "--store-path",
                store_path,
            ],
        )
        rc = run_command(wf, args)
        assert rc == 0

    def test_runs_command_empty(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:

        wf = self._wf()
        store_path = str(tmp_path / "db.sqlite")
        args = parse_args(wf, ["runs", "--store-path", store_path])
        rc = run_command(wf, args)
        out = capsys.readouterr().out
        assert rc == 0
        assert "No runs found" in out

    def test_status_with_task_filter_shows_instances(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:

        from reflow import Workflow
        from reflow.stores.sqlite import SqliteStore

        wf = Workflow("wf")

        @wf.job()
        def task(x: Annotated[str, Param(help="X")]) -> str:
            return x

        store_path = str(tmp_path / "db.sqlite")
        with SqliteStore(store_path) as st:
            run = wf.run_local(run_dir=tmp_path / "r", store=st, x="hello")
            run_id = run.run_id

        args = parse_args(
            wf,
            [
                "status",
                run_id,
                "--store-path",
                store_path,
                "--task",
                "task",
            ],
        )
        rc = run_command(wf, args)
        out = capsys.readouterr().out
        assert rc == 0
        assert "task" in out

    def _setup_failed_run(self, tmp_path: Path) -> tuple[Workflow, SqliteStore]:
        wf = _make_array_wf()
        store = new_store(tmp_path)
        store.insert_run("r1", "arraywf", "", {})
        # produce succeeds
        pid = store.insert_task_instance("r1", "produce", None, TaskState.SUBMITTED, {})
        store.update_task_success(pid, ["a", "b", "c", "d", "e"])
        # consume: 3 succeed, 2 fail
        for i in range(3):
            cid = store.insert_task_instance(
                "r1", "consume", i, TaskState.SUBMITTED, {}
            )
            store.update_task_success(cid, f"OUT_{i}")
        for i in range(3, 5):
            cid = store.insert_task_instance(
                "r1", "consume", i, TaskState.SUBMITTED, {}
            )
            store.update_task_failed(
                cid,
                f"Traceback (most recent call last):\n"
                f'  File "worker.py", line 42\n'
                f"RuntimeError: element {i} failed",
            )
        return wf, store

    def test_status_shows_failed_indices(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        wf, store = self._setup_failed_run(tmp_path)
        from reflow.cli import parse_args, run_command

        args = parse_args(wf, ["status", "r1", "--store-path", str(store.path)])
        with patch("reflow.cli._make_store", return_value=store):
            run_command(wf, args)
        out = capsys.readouterr().out
        assert "[3]" in out
        assert "[4]" in out
        assert "FAILED" in out
        # Without --errors, traceback should NOT appear
        assert "RuntimeError" not in out

    def test_status_errors_shows_traceback(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        wf, store = self._setup_failed_run(tmp_path)
        from reflow.cli import parse_args, run_command

        args = parse_args(
            wf, ["status", "r1", "--errors", "--store-path", str(store.path)]
        )
        with patch("reflow.cli._make_store", return_value=store):
            run_command(wf, args)
        out = capsys.readouterr().out
        assert "RuntimeError: element 3 failed" in out
        assert "RuntimeError: element 4 failed" in out

    def test_status_long_traceback_truncated(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        wf = _make_simple_wf()
        store = new_store(tmp_path)
        store.insert_run("r1", "test", "", {})
        iid = store.insert_task_instance("r1", "step_a", None, TaskState.SUBMITTED, {})
        # Create a traceback longer than 15 lines
        long_tb = "\n".join(f"  line {i}: something" for i in range(30))
        store.update_task_failed(iid, long_tb)

        from reflow.cli import parse_args, run_command

        args = parse_args(
            wf, ["status", "r1", "--errors", "--store-path", str(store.path)]
        )
        with patch("reflow.cli._make_store", return_value=store):
            run_command(wf, args)
        out = capsys.readouterr().out
        assert "more lines" in out

    def test_status_json_includes_failed_instances(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        wf, store = self._setup_failed_run(tmp_path)
        from reflow.cli import parse_args, run_command

        args = parse_args(
            wf, ["status", "r1", "--json", "--store-path", str(store.path)]
        )
        with patch("reflow.cli._make_store", return_value=store):
            run_command(wf, args)
        out = capsys.readouterr().out
        data = json.loads(out)
        assert "failed_instances" in data
        assert len(data["failed_instances"]) == 2


class TestRunsAndCancel:
    """Choosing runs to list or cancel."""

    def _setup(self, tmp_path: Path) -> tuple[Workflow, SqliteStore]:
        wf = _make_simple_wf()
        store = new_store(tmp_path)
        for i in range(25):
            store.insert_run(f"run-{i:03d}", "test", "", {})
        return wf, store

    def test_runs_default_last_20(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        wf, store = self._setup(tmp_path)
        from reflow.cli import parse_args, run_command

        args = parse_args(wf, ["runs", "--store-path", str(store.path)])
        with patch("reflow.cli._make_store", return_value=store):
            run_command(wf, args)
        out = capsys.readouterr().out
        # Should show 20 runs + the hint line
        run_lines = [l for l in out.splitlines() if l.strip().startswith("run-")]
        assert len(run_lines) == 20
        assert "--all" in out

    def test_runs_all_flag(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        wf, store = self._setup(tmp_path)
        from reflow.cli import parse_args, run_command

        args = parse_args(wf, ["runs", "--all", "--store-path", str(store.path)])
        with patch("reflow.cli._make_store", return_value=store):
            run_command(wf, args)
        out = capsys.readouterr().out
        run_lines = [l for l in out.splitlines() if l.strip().startswith("run-")]
        assert len(run_lines) == 25

    def test_runs_last_n(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        wf, store = self._setup(tmp_path)
        from reflow.cli import parse_args, run_command

        args = parse_args(wf, ["runs", "--last", "5", "--store-path", str(store.path)])
        with patch("reflow.cli._make_store", return_value=store):
            run_command(wf, args)
        out = capsys.readouterr().out
        run_lines = [l for l in out.splitlines() if l.strip().startswith("run-")]
        assert len(run_lines) == 5

    def test_runs_status_filter(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        wf = _make_simple_wf()
        store = new_store(tmp_path)
        store.insert_run("r-ok", "test", "", {})
        store.insert_run("r-fail", "test", "", {})
        store.update_run_status("r-fail", RunState.FAILED)

        from reflow.cli import parse_args, run_command

        args = parse_args(
            wf, ["runs", "--status", "FAILED", "--store-path", str(store.path)]
        )
        with patch("reflow.cli._make_store", return_value=store):
            run_command(wf, args)
        out = capsys.readouterr().out
        assert "r-fail" in out
        assert "r-ok" not in out

    def test_cancel_multiple_ids_with_yes(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        wf = _make_simple_wf()
        store = new_store(tmp_path)
        store.insert_run("r1", "test", "", {})
        store.insert_run("r2", "test", "", {})
        store.insert_task_instance("r1", "step_a", None, TaskState.SUBMITTED, {})
        store.insert_task_instance("r2", "step_a", None, TaskState.SUBMITTED, {})

        from reflow.cli import parse_args, run_command

        args = parse_args(
            wf, ["cancel", "r1", "r2", "--yes", "--store-path", str(store.path)]
        )
        with patch("reflow.cli._make_store", return_value=store):
            run_command(wf, args)
        out = capsys.readouterr().out
        assert "2" in out  # "Cancelled 2 task instance(s)"

    def test_cancel_single_id_no_prompt(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        wf = _make_simple_wf()
        store = new_store(tmp_path)
        store.insert_run("r1", "test", "", {})
        store.insert_task_instance("r1", "step_a", None, TaskState.SUBMITTED, {})

        from reflow.cli import parse_args, run_command

        # Single ID should not prompt even without --yes
        args = parse_args(wf, ["cancel", "r1", "--store-path", str(store.path)])
        with patch("reflow.cli._make_store", return_value=store):
            run_command(wf, args)
        out = capsys.readouterr().out
        assert "Cancelled" in out

    def test_cancel_multi_aborted_without_yes(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        wf = _make_simple_wf()
        store = new_store(tmp_path)
        store.insert_run("r1", "test", "", {})
        store.insert_run("r2", "test", "", {})

        from reflow.cli import parse_args, run_command

        args = parse_args(wf, ["cancel", "r1", "r2", "--store-path", str(store.path)])
        with (
            patch("reflow.cli._make_store", return_value=store),
            patch("builtins.input", return_value="n"),
        ):
            rc = run_command(wf, args)
        assert rc == 1
        out = capsys.readouterr().out
        assert "Aborted" in out

    def test_cancel_multi_run_eof_aborts(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:

        from reflow import Workflow
        from reflow.stores.sqlite import SqliteStore

        wf = Workflow("wf")

        @wf.job()
        def task(x: Annotated[str, Param(help="X")]) -> str:
            return x

        store_path = str(tmp_path / "db.sqlite")
        with SqliteStore(store_path) as st:
            run1 = wf.run_local(run_dir=tmp_path / "r1", store=st, x="a")
            run2 = wf.run_local(run_dir=tmp_path / "r2", store=st, x="b")

        monkeypatch.setattr(
            "builtins.input", lambda _: (_ for _ in ()).throw(EOFError())
        )
        args = parse_args(
            wf,
            [
                "cancel",
                run1.run_id,
                run2.run_id,
                "--store-path",
                store_path,
            ],
        )
        rc = run_command(wf, args)
        assert rc == 1
        assert "Aborted" in capsys.readouterr().out


class TestForce:
    """--force, --force-tasks, and task-local parameters."""

    @staticmethod
    def _make_wf() -> Workflow:
        wf = Workflow("force_test")

        @wf.job()
        def task_a(
            x: Annotated[str, Param(help="X")],
            run_dir: RunDir = RunDir(),
        ) -> str:
            return "ok"

        return wf

    def test_force_flag_parses(self) -> None:

        wf = self._make_wf()
        args = parse_args(
            wf,
            ["submit", "--run-dir", "/tmp/r", "--x", "v", "--force"],
        )
        assert args.force is True

    def test_force_tasks_flag_parses(self) -> None:

        wf = self._make_wf()
        args = parse_args(
            wf,
            ["submit", "--run-dir", "/tmp/r", "--x", "v", "--force-tasks", "task_a"],
        )
        assert args.force_tasks == ["task_a"]

    def test_force_tasks_multiple(self) -> None:

        wf = self._make_wf()
        args = parse_args(
            wf,
            [
                "submit",
                "--run-dir",
                "/tmp/r",
                "--x",
                "v",
                "--force-tasks",
                "task_a",
                "task_b",
            ],
        )
        assert args.force_tasks == ["task_a", "task_b"]

    def test_defaults_without_flags(self) -> None:

        wf = self._make_wf()
        args = parse_args(
            wf,
            ["submit", "--run-dir", "/tmp/r", "--x", "v"],
        )
        assert args.force is False
        assert args.force_tasks is None

    def test_force_stored_in_parameters(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:

        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = self._make_wf()
        store_path = str(tmp_path / "db.sqlite")

        args = parse_args(
            wf,
            [
                "submit",
                "--run-dir",
                str(tmp_path / "r"),
                "--x",
                "v",
                "--force",
                "--store-path",
                store_path,
            ],
        )
        run_command(wf, args)

        st = SqliteStore(store_path)
        st.init()
        runs = st.list_runs(graph_name="force_test")
        params = st.get_run_parameters(runs[-1]["run_id"])
        assert params.get("__force__") is True
        # x should be a normal parameter, not contaminated by force
        assert params.get("x") == "v"

    def test_force_tasks_stored_in_parameters(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:

        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = self._make_wf()
        store_path = str(tmp_path / "db.sqlite")

        args = parse_args(
            wf,
            [
                "submit",
                "--run-dir",
                str(tmp_path / "r"),
                "--x",
                "v",
                "--force-tasks",
                "task_a",
                "--store-path",
                store_path,
            ],
        )
        run_command(wf, args)

        st = SqliteStore(store_path)
        st.init()
        runs = st.list_runs(graph_name="force_test")
        params = st.get_run_parameters(runs[-1]["run_id"])
        assert params.get("__force_tasks__") == ["task_a"]
        assert "__force__" not in params

    def test_force_flag_in_help(self) -> None:

        wf = self._make_wf()
        # parse_args with ["submit", "--help"] would SystemExit,
        # so just verify the flag is accepted by parsing it.
        args = parse_args(
            wf,
            ["submit", "--run-dir", "/tmp/r", "--x", "v", "--force"],
        )
        assert args.force is True
        # And without it, it defaults to False (not an unknown arg)
        args2 = parse_args(
            wf,
            ["submit", "--run-dir", "/tmp/r", "--x", "v"],
        )
        assert args2.force is False

    def test_force_not_leaked_as_task_param(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """--force and --force-tasks should not appear as task parameters."""
        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = self._make_wf()
        store_path = str(tmp_path / "db.sqlite")

        args = parse_args(
            wf,
            [
                "submit",
                "--run-dir",
                str(tmp_path / "r"),
                "--x",
                "v",
                "--force",
                "--force-tasks",
                "task_a",
                "--store-path",
                store_path,
            ],
        )
        run_command(wf, args)

        st = SqliteStore(store_path)
        st.init()
        runs = st.list_runs(graph_name="force_test")
        params = st.get_run_parameters(runs[-1]["run_id"])
        # These should not be present as regular parameters
        assert "force" not in params
        assert "force_tasks" not in params

    def test_task_local_params_stored(self, tmp_path: Path) -> None:
        """Task-local params (--task.param) are stored under __task_params__."""
        from reflow import Config, Workflow
        from reflow.stores.sqlite import SqliteStore

        # dry-run so submit_run does not call sbatch
        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def convert(
            chunk_size: Annotated[int, Param(help="chunk", namespace="local")],
        ) -> str:
            return str(chunk_size)

        store_path = str(tmp_path / "db.sqlite")
        args = parse_args(
            wf,
            [
                "submit",
                "--run-dir",
                str(tmp_path / "r"),
                "--store-path",
                store_path,
                "--convert-chunk-size",
                "256",
            ],
        )
        run_command(wf, args)
        with SqliteStore(store_path) as st:
            runs = st.list_runs()
            assert runs
            params = st.get_run_parameters(runs[0]["run_id"])
        assert "__task_params__" in params
        assert params["__task_params__"]["convert"]["chunk_size"] == 256


class TestRunDir:
    """Finding a run's directory."""

    def _make_wf(self) -> Workflow:

        from reflow import Workflow

        wf = Workflow("wf")

        @wf.job()
        def task(x: Annotated[str, Param(help="X")]) -> str:
            return x

        return wf

    def test_resolve_from_args_run_dir(self, tmp_path: Path) -> None:
        from unittest.mock import MagicMock

        from reflow.cli import _resolve_run_dir

        args = MagicMock()
        args.run_dir = str(tmp_path)
        result = _resolve_run_dir(args, None)
        assert result == tmp_path

    def test_resolve_from_store_params(self, tmp_path: Path) -> None:
        from unittest.mock import MagicMock

        from reflow.cli import _resolve_run_dir

        st = new_store(tmp_path)
        st.insert_run("r1", "wf", "u", {"run_dir": str(tmp_path)})

        args = MagicMock()
        args.run_dir = None
        args.run_id = "r1"
        result = _resolve_run_dir(args, st)
        assert result == tmp_path
        st.close()

    def test_resolve_no_run_id_raises(self, tmp_path: Path) -> None:
        from unittest.mock import MagicMock

        from reflow.cli import _resolve_run_dir

        args = MagicMock()
        args.run_dir = None
        args.run_id = None
        with pytest.raises(ValueError, match="run_dir is required"):
            _resolve_run_dir(args, None)

    def test_resolve_missing_run_dir_in_store_raises(self, tmp_path: Path) -> None:
        from unittest.mock import MagicMock

        from reflow.cli import _resolve_run_dir

        st = new_store(tmp_path)
        st.insert_run("r1", "wf", "u", {})  # no run_dir in params

        args = MagicMock()
        args.run_dir = None
        args.run_id = "r1"
        with pytest.raises(KeyError):
            _resolve_run_dir(args, st)
        st.close()


class TestDag:
    """The dag command's formats."""

    @staticmethod
    def _make_wf() -> Workflow:
        """A workflow with an array task and a multi-parent node, mirroring
        the shape of a real conversion pipeline."""
        wf = Workflow("dagfmt")

        @wf.job()
        def gather_sources() -> list[str]:
            return ["a", "b"]

        @wf.job()
        def prepare_shared(
            s: Annotated[list[str], Result(step="gather_sources")],
        ) -> str:
            return "shared"

        @wf.array_job()
        def download_source(
            item: Annotated[str, Result(step="gather_sources")],
        ) -> str:
            return item

        @wf.array_job()
        def convert_source(
            d: Annotated[str, Result(step="download_source")],
            p: Annotated[str, Result(step="prepare_shared", broadcast=True)],
        ) -> str:
            return d

        return wf

    def test_dag_default_is_text(self, capsys: pytest.CaptureFixture[str]) -> None:
        from reflow.cli import parse_args, run_command

        wf = self._make_wf()
        args = parse_args(wf, ["dag"])
        assert args.format == "text"
        rc = run_command(wf, args)
        out = capsys.readouterr().out
        assert rc == 0
        # Array tasks carry the [array] suffix; multi-parent shows both deps
        assert "download_source [array]" in out
        assert "convert_source [array]  <- download_source, prepare_shared" in out

    def test_dag_format_text_explicit(self, capsys: pytest.CaptureFixture[str]) -> None:
        from reflow.cli import parse_args, run_command

        wf = self._make_wf()
        rc = run_command(wf, parse_args(wf, ["dag", "--format", "text"]))
        out = capsys.readouterr().out
        assert rc == 0
        assert "gather_sources" in out

    def test_dag_format_mermaid(self, capsys: pytest.CaptureFixture[str]) -> None:
        from reflow.cli import parse_args, run_command

        wf = self._make_wf()
        rc = run_command(wf, parse_args(wf, ["dag", "--format", "mermaid"]))
        out = capsys.readouterr().out
        assert rc == 0
        assert out.startswith("flowchart TD")
        # Array tasks use the subroutine shape [[...]]
        assert "download_source[[download_source]]" in out
        assert "convert_source[[convert_source]]" in out
        # Singletons use the plain box
        assert "gather_sources[gather_sources]" in out
        # Edges render with arrows
        assert "gather_sources --> download_source" in out
        assert "prepare_shared --> convert_source" in out

    def test_dag_format_dot(self, capsys: pytest.CaptureFixture[str]) -> None:
        from reflow.cli import parse_args, run_command

        wf = self._make_wf()
        rc = run_command(wf, parse_args(wf, ["dag", "--format", "dot"]))
        out = capsys.readouterr().out
        assert rc == 0
        assert out.startswith("digraph reflow {")
        assert out.rstrip().endswith("}")
        # Array tasks get doubled borders
        assert '"download_source" [peripheries=2];' in out
        assert '"convert_source" [peripheries=2];' in out
        # Singletons have no peripheries attribute
        assert '"gather_sources";' in out
        # Edges are quoted
        assert '"gather_sources" -> "download_source";' in out

    def test_dag_invalid_format_rejected(self) -> None:
        from reflow.cli import parse_args

        wf = self._make_wf()
        with pytest.raises(SystemExit):
            parse_args(wf, ["dag", "--format", "nonsense"])

    def test_dag_format_phart_when_available(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """If phart + networkx are importable, phart output is produced."""
        pytest.importorskip("phart")
        pytest.importorskip("networkx")
        from reflow.cli import parse_args, run_command

        wf = self._make_wf()
        rc = run_command(wf, parse_args(wf, ["dag", "--format", "phart"]))
        out = capsys.readouterr().out
        assert rc == 0
        # All task names appear in the rendered diagram
        for name in (
            "gather_sources",
            "prepare_shared",
            "download_source",
            "convert_source",
        ):
            assert name in out
        # Array tasks carry the [array] suffix; singletons do not.
        assert "download_source [array]" in out
        assert "gather_sources [array]" not in out

    def test_dag_format_phart_ascii_flag(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """--ascii forces 7-bit output (no Unicode arrows)."""
        pytest.importorskip("phart")
        pytest.importorskip("networkx")
        from reflow.cli import parse_args, run_command

        wf = self._make_wf()
        rc = run_command(wf, parse_args(wf, ["dag", "--format", "phart", "--ascii"]))
        out = capsys.readouterr().out
        assert rc == 0
        # No Unicode downward arrow in ASCII mode
        assert "\u2193" not in out
        assert "gather_sources" in out

    def test_dag_phart_missing_falls_back_to_text(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """When phart can't be imported, dag prints text to stdout and a hint
        to stderr, still returning 0."""
        from reflow.cli import parse_args, run_command

        wf = self._make_wf()

        real_import = (
            __builtins__["__import__"]
            if isinstance(__builtins__, dict)
            else __builtins__.__import__
        )

        def blocked_import(name, *a, **k):
            if name == "phart" or name.startswith("phart."):
                raise ImportError("No module named 'phart'")
            return real_import(name, *a, **k)

        with patch("builtins.__import__", side_effect=blocked_import):
            rc = run_command(wf, parse_args(wf, ["dag", "--format", "phart"]))

        captured = capsys.readouterr()
        assert rc == 0
        # Text diagram on stdout
        assert "download_source [array]" in captured.out
        # Actionable hint on stderr, not stdout
        assert "pip install" in captured.err
        assert "pretty" in captured.err
        assert "phart" not in captured.out

    def test_dag_phart_hint_goes_to_stderr_only(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """The fallback hint must not pollute stdout (so redirects stay clean)."""
        from reflow.cli import parse_args, run_command

        wf = self._make_wf()

        real_import = (
            __builtins__["__import__"]
            if isinstance(__builtins__, dict)
            else __builtins__.__import__
        )

        def blocked_import(name, *a, **k):
            if name == "phart" or name.startswith("phart."):
                raise ImportError("blocked")
            return real_import(name, *a, **k)

        with patch("builtins.__import__", side_effect=blocked_import):
            run_command(wf, parse_args(wf, ["dag", "--format", "phart"]))

        captured = capsys.readouterr()
        # stdout is a valid text diagram with no warning text mixed in
        assert "not installed" not in captured.out
        assert "not installed" in captured.err
