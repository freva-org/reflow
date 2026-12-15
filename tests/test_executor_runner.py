"""Executors run scheduler commands through a runner, behind a prefix."""

from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import Path
from unittest.mock import patch

import pytest

from reflow.executors import Executor, JobResources, JobStatus
from reflow.executors.flux import FluxExecutor
from reflow.executors.local import LocalExecutor
from reflow.executors.lsf import LSFExecutor
from reflow.executors.pbs import PBSExecutor
from reflow.executors.sge import SGEExecutor
from reflow.executors.slurm import SlurmExecutor
from reflow.executors.util import CommandResult, ExecutorError

SUDO = ["sudo", "-n", "-u", "jane", "--"]

#: What each scheduler prints when it accepts a job.
SUBMITTED = {
    "sbatch": "123",
    "qsub-pbs": "123.server",
    "bsub": "Job <123> is submitted to queue <normal>.",
    "qsub-sge": 'Your job 123 ("demo") has been submitted',
    "flux": "ƒ123",
}


class Recorder:
    """A runner that records every command and answers with canned output."""

    def __init__(self, stdout: str = "", returncode: int = 0, stderr: str = "") -> None:
        self.calls: list[tuple[list[str], bool]] = []
        self.stdout = stdout
        self.stderr = stderr
        self.returncode = returncode

    def __call__(self, cmd: list[str], *, check: bool = True) -> CommandResult:
        self.calls.append((cmd, check))
        result = CommandResult(cmd, self.stdout, self.stderr, self.returncode)
        if check and self.returncode:
            raise ExecutorError(result)
        return result

    @property
    def commands(self) -> list[list[str]]:
        return [cmd for cmd, _ in self.calls]


def _slurm(runner: Recorder) -> Executor:
    return SlurmExecutor(sbatch="/usr/bin/sbatch", runner=runner)


def _pbs(runner: Recorder) -> Executor:
    return PBSExecutor(array_flag="-J", runner=runner)


def _lsf(runner: Recorder) -> Executor:
    return LSFExecutor(runner=runner)


def _sge(runner: Recorder) -> Executor:
    return SGEExecutor(runner=runner)


def _flux(runner: Recorder) -> Executor:
    return FluxExecutor(runner=runner)


BACKENDS: list[tuple[str, Callable[[Recorder], Executor]]] = [
    ("sbatch", _slurm),
    ("qsub-pbs", _pbs),
    ("bsub", _lsf),
    ("qsub-sge", _sge),
    ("flux", _flux),
]
IDS = [name for name, _ in BACKENDS]


def _resources() -> JobResources:
    return JobResources(
        job_name="demo",
        output_path=Path("/home/jane/out.log"),
        submit_options={"account": "bb1234"},
    )


@pytest.mark.parametrize(("name", "make"), BACKENDS, ids=IDS)
class TestEveryBackend:
    """Every scheduler backend, through a recording runner."""

    def test_submit_runs_build_submit_behind_the_prefix(
        self, name: str, make: Callable[[Recorder], Executor]
    ) -> None:
        runner = Recorder(SUBMITTED[name])
        executor = make(runner).with_prefix(SUDO)
        command = ["/sw/bin/plugin-runner", "--run", "42"]
        job_id = executor.submit(_resources(), command)
        assert job_id.lstrip("ƒ") == "123"
        submitted, check = runner.calls[0]
        assert submitted == [*SUDO, *executor.build_submit(_resources(), command)]
        assert check is True

    def test_every_command_gets_the_prefix(
        self, name: str, make: Callable[[Recorder], Executor]
    ) -> None:
        runner = Recorder()
        executor = make(runner).with_prefix(SUDO)
        executor.cancel("123")
        executor.job_status("123")
        executor.job_states("123")
        executor.job_state("123")
        assert runner.calls, "no command ran"
        assert all(cmd[: len(SUDO)] == SUDO for cmd in runner.commands)

    def test_without_prefix_nothing_is_added(
        self, name: str, make: Callable[[Recorder], Executor]
    ) -> None:
        runner = Recorder(SUBMITTED[name])
        executor = make(runner)
        command = ["true"]
        executor.submit(_resources(), command)
        assert runner.commands[0] == executor.build_submit(_resources(), command)

    def test_runner_replaces_run_cmd(
        self, name: str, make: Callable[[Recorder], Executor]
    ) -> None:
        runner = Recorder(SUBMITTED[name])
        executor = make(runner)
        module = type(executor).__module__
        with patch(f"{module}.run_cmd", side_effect=AssertionError("not used")):
            executor.submit(_resources(), ["true"])
            executor.cancel("123")
            executor.job_status("123")

    def test_refused_sudo_leaves_the_state_unknown(
        self, name: str, make: Callable[[Recorder], Executor]
    ) -> None:
        """A refused command must never read as an ended job."""
        runner = Recorder(returncode=1, stderr="sudo: a password is required")
        executor = make(runner).with_prefix(SUDO)
        with pytest.raises(ExecutorError):
            executor.cancel("123")
        assert executor.job_status("123").status is JobStatus.UNKNOWN
        assert executor.job_states("123").overall().status is JobStatus.UNKNOWN
        with pytest.raises(ExecutorError):
            executor.submit(_resources(), ["true"])

    def test_dry_run_logs_the_prefixed_command(
        self,
        name: str,
        make: Callable[[Recorder], Executor],
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        runner = Recorder()
        executor = make(runner).with_prefix(SUDO)
        executor.mode = "dry-run"  # type: ignore[attr-defined]
        with caplog.at_level(logging.INFO):
            assert executor.submit(_resources(), ["true"]) == "DRYRUN"
        assert runner.calls == []
        assert "sudo -n -u jane --" in caplog.text


class TestWithPrefix:
    """Per-user copies of an executor."""

    def test_copy_keeps_type_runner_and_settings(self) -> None:
        runner = Recorder()
        base = SlurmExecutor(sbatch="/usr/bin/sbatch", runner=runner)
        jane = base.with_prefix(SUDO)
        assert isinstance(jane, SlurmExecutor) and jane is not base
        assert jane.runner is runner and jane.sbatch == "/usr/bin/sbatch"
        assert jane.prefix == tuple(SUDO) and base.prefix == ()

    def test_prefix_given_to_the_constructor(self) -> None:
        runner = Recorder()
        SlurmExecutor(runner=runner, prefix=SUDO).cancel("1")
        assert runner.commands == [[*SUDO, "scancel", "1"]]

    def test_with_empty_prefix_removes_it(self) -> None:
        runner = Recorder()
        SlurmExecutor(runner=runner, prefix=SUDO).with_prefix([]).cancel("1")
        assert runner.commands == [["scancel", "1"]]

    def test_pbs_is_not_detected_again(self) -> None:
        runner = Recorder("OpenPBS 23.06")
        base = PBSExecutor(runner=runner)
        assert base.array_flag == "-J" and len(runner.calls) == 1
        jane = base.with_prefix(SUDO)
        assert jane.array_flag == "-J" and len(runner.calls) == 1


class TestPBSDetection:
    """``qstat --version`` goes through the runner too."""

    def test_detection_goes_through_runner_and_prefix(self) -> None:
        runner = Recorder("Torque 6.1")
        executor = PBSExecutor(runner=runner, prefix=SUDO)
        assert executor.array_flag == "-t"
        assert runner.commands == [[*SUDO, "qstat", "--version"]]

    def test_failed_detection_defaults_to_pro(self) -> None:
        assert PBSExecutor(runner=Recorder(returncode=1)).array_flag == "-J"


class TestLocal:
    """The local executor runs its command behind the prefix."""

    def test_runs_the_command_behind_the_prefix(self) -> None:
        runner = Recorder()
        executor = LocalExecutor(runner=runner, prefix=SUDO)
        executor.submit(_resources(), ["echo", "hi"])
        assert runner.calls == [([*SUDO, "echo", "hi"], False)]
        assert executor.build_submit(_resources(), ["echo", "hi"]) == ["echo", "hi"]


class TestCustomExecutor:
    """Executors written outside reflow."""

    class Minimal(Executor):
        """An executor that only runs its command."""

        def submit(self, resources: JobResources, command: list[str]) -> str:
            return self._run(command).stdout

        def cancel(self, job_id: str) -> None:
            pass

        def job_state(self, job_id: str) -> str | None:
            return None

    def test_build_submit_is_optional(self) -> None:
        with pytest.raises(NotImplementedError, match="Minimal"):
            self.Minimal().build_submit(_resources(), ["true"])

    def test_default_runner_outside_reflow(self) -> None:
        """A module without its own ``run_cmd`` gets reflow's."""
        result = CommandResult(["x"], "7", "", 0)
        with patch("reflow.executors.run_cmd", return_value=result) as run:
            assert self.Minimal(prefix=["env"]).submit(_resources(), ["x"]) == "7"
        run.assert_called_once_with(["env", "x"])
