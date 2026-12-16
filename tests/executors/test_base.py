"""What every executor shares: commands, resources, options, states.

The backends themselves are in test_<backend>.py; what must hold for all
of them alike is in test_portability.py.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from unittest.mock import patch

import pytest

from reflow import (
    Config,
    FluxExecutor,
    LocalExecutor,
    LSFExecutor,
    PBSExecutor,
    SGEExecutor,
    SlurmExecutor,
)
from reflow.config import _rosetta_stone
from reflow.executors import (
    ElementState,
    Executor,
    JobResources,
    JobStates,
    JobStatus,
    summarise,
    util,
)
from reflow.executors.util import CommandResult, ExecutorError
from reflow.workflow._helpers import default_executor, resolve_executor, resolve_index

from ..helpers import Scripted

Q, R, E, U = JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.ENDED, JobStatus.UNKNOWN
SUDO = ["sudo", "-n", "-u", "jane", "--"]


# --- running a command ---------------------------------------------------------


class TestRunCmd:
    # util.run_cmd, not imported by name: Minimal, below, must find no
    # run_cmd in this module.

    def test_captures_and_strips_both_streams(self) -> None:
        done = util.run_cmd(["bash", "-c", "printf '  out  '; echo warn >&2"])
        assert (done.stdout, done.stderr, done.returncode) == ("out", "warn", 0)

    def test_failure_raises_with_the_result(self) -> None:
        with pytest.raises(ExecutorError) as raised:
            util.run_cmd(["bash", "-c", "echo boom >&2; exit 3"])
        error = raised.value
        assert error.result.returncode == 3 and "boom" in error.result.stderr
        assert isinstance(error, RuntimeError)
        assert "bash" in str(error) and "3" in str(error) and "boom" in str(error)

    def test_check_false_returns_the_failure(self) -> None:
        done = util.run_cmd(
            ["bash", "-c", "echo out; echo err >&2; exit 1"], check=False
        )
        assert (done.stdout, done.stderr, done.returncode) == ("out", "err", 1)

    def test_timeout_cwd_and_env(self, tmp_path: Path) -> None:
        with pytest.raises(subprocess.TimeoutExpired):
            util.run_cmd(["sleep", "10"], timeout=0.1)
        assert str(tmp_path) in util.run_cmd(["pwd"], cwd=str(tmp_path)).stdout
        env = {**os.environ, "REFLOW_TEST_VAR": "sentinel"}
        assert util.run_cmd(
            ["bash", "-c", "echo $REFLOW_TEST_VAR"], env=env
        ).stdout == ("sentinel")

    def test_missing_command_raises(self) -> None:
        with pytest.raises((ExecutorError, FileNotFoundError)):
            util.run_cmd(["__reflow_no_such_binary__"])

    def test_command_result_fields(self) -> None:
        done = CommandResult(cmd=["echo", "hi"], stdout="hi", stderr="", returncode=0)
        assert (done.cmd, done.stdout, done.stderr, done.returncode) == (
            ["echo", "hi"],
            "hi",
            "",
            0,
        )


# --- resources -----------------------------------------------------------------


class TestJobResources:
    def test_properties_read_submit_options(self) -> None:
        options = {
            "partition": "gpu",
            "account": "acc",
            "mail_user": "u@e",
            "mail_type": "ALL",
            "signal": "B:INT@30",
        }
        res = JobResources(job_name="test", submit_options=options)
        assert (res.partition, res.account, res.signal) == ("gpu", "acc", "B:INT@30")
        assert (res.mail_user, res.mail_type) == ("u@e", "ALL")
        assert res.extra is res.submit_options  # the old name

    def test_properties_default_to_none(self) -> None:
        res = JobResources(job_name="test")
        assert (res.partition, res.account, res.signal) == (None, None, None)

    def test_extra_merges_into_submit_options(self) -> None:
        res = JobResources(submit_options={"a": 1}, extra={"b": 2})
        assert res.submit_options == {"a": 1, "b": 2}

    def test_paths_are_taken_from_the_workdir(self) -> None:
        res = JobResources(workdir=Path("/work/run"))
        assert res.in_workdir(Path("logs/out")) == Path("/work/run/logs/out")
        assert res.in_workdir(Path("/abs/out")) == Path("/abs/out")
        assert res.in_workdir(None) is None
        assert JobResources().in_workdir(Path("out")) == Path("out")


# --- the base class -----------------------------------------------------------------


class TestOptions:
    @pytest.mark.parametrize(
        ("key", "value", "flags"),
        [
            ("partition", "gpu", ["--partition", "gpu"]),
            ("mail_type", "END", ["--mail-type", "END"]),
            ("-x", "y", ["-x", "y"]),
            ("exclusive", True, ["--exclusive"]),
            ("exclude", ["n1", "n2"], ["--exclude", "n1", "--exclude", "n2"]),
            ("key", None, []),
            ("key", False, []),
        ],
    )
    def test_long_options(self, key: str, value: object, flags: list[str]) -> None:
        assert LocalExecutor()._render_submit_option(key, value) == flags

    @pytest.mark.parametrize(
        ("key", "value", "flags"),
        [
            ("R", "span[hosts=1]", ["-R", "span[hosts=1]"]),
            ("x", True, ["-x"]),
            ("P", ["a", "b"], ["-P", "a", "-P", "b"]),
            ("key", None, []),
            ("key", False, []),
        ],
    )
    def test_single_dash_options(
        self, key: str, value: object, flags: list[str]
    ) -> None:
        assert LocalExecutor()._render_dash_option(key, value) == flags

    def test_normalising_maps_aliases_and_drops_internal_keys(self) -> None:
        options = {"python": "/usr/bin/python", "partition": "gpu", "sbatch": "x"}
        assert SlurmExecutor(mode="dry-run")._normalize_options(options) == {
            "partition": "gpu"
        }
        pbs = PBSExecutor(mode="dry-run", array_flag="-J")
        assert pbs._normalize_options({"partition": "compute", "signal": "USR1"}) == {
            "queue": "compute",
            "signal": "USR1",
        }
        assert pbs._normalize_options({"queue": "batch", "partition": "compute"}) == {
            "queue": "batch"  # the native key wins
        }
        local = LocalExecutor()._normalize_options(
            {"partition": "gpu", "account": "proj", "python": "/usr/bin/python"}
        )
        assert local == {"partition": "gpu", "account": "proj"}  # no aliases

    def test_default_dependency_is_slurms(self) -> None:
        assert LocalExecutor().dependency_options(["123", "456"]) == {
            "dependency": "afterany:123:456"
        }


class Minimal(Executor):
    """An executor written outside reflow: it only runs its command."""

    def submit(self, resources: JobResources, command: list[str]) -> str:
        return self._run(command).stdout

    def cancel(self, job_id: str) -> None:
        pass

    def job_state(self, job_id: str) -> str | None:
        return None


class TestCustomExecutor:
    def test_build_submit_is_optional(self) -> None:
        with pytest.raises(NotImplementedError, match="Minimal"):
            Minimal().build_submit(JobResources(), ["true"])

    def test_default_runner_outside_reflow(self) -> None:
        """A module without its own ``run_cmd`` gets reflow's."""
        done = CommandResult(["x"], "7", "", 0)
        with patch("reflow.executors.run_cmd", return_value=done) as run:
            assert Minimal(prefix=["env"]).submit(JobResources(), ["x"]) == "7"
        run.assert_called_once_with(["env", "x"])

    def test_states_default_to_unknown_and_dry_runs_ended(self) -> None:
        executor = Minimal()
        assert executor.job_status("1").status is U
        assert executor.job_status("DRYRUN").status is E
        assert executor.job_states("1") == JobStates()


class TestWithPrefix:
    def test_copy_keeps_type_runner_and_settings(self) -> None:
        runner = Scripted()
        base = SlurmExecutor(sbatch="/usr/bin/sbatch", runner=runner)
        jane = base.with_prefix(SUDO)
        assert isinstance(jane, SlurmExecutor) and jane is not base
        assert jane.runner is runner and jane.sbatch == "/usr/bin/sbatch"
        assert jane.prefix == tuple(SUDO) and base.prefix == ()

    def test_prefix_from_the_constructor_and_removing_it(self) -> None:
        runner = Scripted()
        SlurmExecutor(runner=runner, prefix=SUDO).cancel("1")
        SlurmExecutor(runner=runner, prefix=SUDO).with_prefix([]).cancel("2")
        assert runner.commands == [[*SUDO, "scancel", "1"], ["scancel", "2"]]


# --- states -----------------------------------------------------------------


class TestStates:
    @pytest.mark.parametrize(
        ("statuses", "expected"),
        [([E, R, Q], R), ([E, Q, U], Q), ([E, U], U), ([E, E], E)],
    )
    def test_alive_wins(self, statuses: list[JobStatus], expected: JobStatus) -> None:
        assert summarise(ElementState(s) for s in statuses).status is expected

    def test_nothing_listed_gives_the_default(self) -> None:
        assert summarise([]).status is U
        assert JobStates(default=ElementState(E)).overall().status is E

    def test_a_plain_listing_covers_every_index(self) -> None:
        assert JobStates(elements={None: ElementState(R)}).get(17).active


# --- picking an executor ---------------------------------------------------------


class TestPickingAnExecutor:
    @pytest.mark.parametrize(
        ("name", "kind"),
        [
            ("pbs", PBSExecutor),
            ("PBS", PBSExecutor),
            ("lsf", LSFExecutor),
            ("Lsf", LSFExecutor),
            ("sge", SGEExecutor),
            ("flux", FluxExecutor),
            ("local", LocalExecutor),
        ],
    )
    def test_by_name(self, name: str, kind: type[Executor]) -> None:
        assert isinstance(resolve_executor(name), kind)

    def test_none_instances_and_unknown_names(self) -> None:
        assert resolve_executor(None) is None
        executor = FluxExecutor(mode="dry-run")
        assert resolve_executor(executor) is executor
        with pytest.raises(ValueError, match="Unknown executor"):
            resolve_executor("unicorn")

    @pytest.mark.parametrize(
        ("mode", "kind"),
        [
            ("sbatch", SlurmExecutor),
            ("dry-run", SlurmExecutor),
            (None, SlurmExecutor),
            ("qsub-pbs", PBSExecutor),
            ("qsub", PBSExecutor),
            ("bsub", LSFExecutor),
            ("qsub-sge", SGEExecutor),
            ("flux", FluxExecutor),
        ],
    )
    def test_by_mode(
        self, mode: str | None, kind: type[Executor], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        if mode is None:
            monkeypatch.delenv("REFLOW_MODE", raising=False)
        else:
            monkeypatch.setenv("REFLOW_MODE", mode)
        assert isinstance(default_executor(Config()), kind)

    def test_mode_from_config_unless_the_environment_says(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        config = Config({"executor": {"mode": "bsub"}})
        monkeypatch.delenv("REFLOW_MODE", raising=False)
        assert isinstance(default_executor(config), LSFExecutor)
        monkeypatch.setenv("REFLOW_MODE", "flux")
        assert isinstance(default_executor(config), FluxExecutor)

    @pytest.mark.parametrize(
        ("mode", "partition"),
        [
            ("sbatch", "partition"),
            ("dry-run", "partition"),
            ("qsub-pbs", "queue"),
            ("bsub", "queue"),
            ("qsub-sge", "queue"),
            ("flux", "queue"),
        ],
    )
    def test_config_words_per_scheduler(self, mode: str, partition: str) -> None:
        assert _rosetta_stone(mode, "partition") == partition
        assert _rosetta_stone(mode, "account") == "account"

    def test_unknown_config_words(self) -> None:
        with pytest.raises(KeyError, match="Unknown workload manager"):
            _rosetta_stone("unicorn", "partition")
        with pytest.raises(KeyError, match="Unknown config key"):
            _rosetta_stone("sbatch", "nonexistent_key")


ARRAY_VARIABLES = [
    "SLURM_ARRAY_TASK_ID",
    "PBS_ARRAY_INDEX",
    "PBS_ARRAYID",
    "LSB_JOBINDEX",
    "SGE_TASK_ID",
    "FLUX_JOB_CC",
    "OAR_ARRAY_INDEX",
]


class TestArrayIndex:
    @pytest.fixture(autouse=True)
    def _no_scheduler(self, monkeypatch: pytest.MonkeyPatch) -> None:
        for name in ARRAY_VARIABLES:
            monkeypatch.delenv(name, raising=False)

    @pytest.mark.parametrize(
        "variable",
        [
            "SLURM_ARRAY_TASK_ID",
            "PBS_ARRAY_INDEX",
            "LSB_JOBINDEX",
            "SGE_TASK_ID",
            "FLUX_JOB_CC",
        ],
    )
    def test_from_each_scheduler(
        self, variable: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(variable, "7")
        assert resolve_index(None) == 7

    def test_given_index_none_and_priority(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        assert resolve_index(None) is None
        assert resolve_index(42) == 42
        monkeypatch.setenv("SLURM_ARRAY_TASK_ID", "1")
        monkeypatch.setenv("PBS_ARRAY_INDEX", "2")
        assert resolve_index(None) == 1

    def test_a_value_that_isnt_a_number_is_skipped(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("PBS_ARRAY_INDEX", "not_a_number")
        monkeypatch.setenv("LSB_JOBINDEX", "5")
        assert resolve_index(None) == 5
