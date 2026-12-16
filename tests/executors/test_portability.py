"""What holds on every scheduler alike, one table per property.

Each backend's own details (its output formats, its states) are in
test_<backend>.py.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from reflow.executors import Executor, JobResources, JobStatus
from reflow.executors.flux import FluxExecutor
from reflow.executors.local import LocalExecutor
from reflow.executors.lsf import LSFExecutor
from reflow.executors.pbs import PBSExecutor
from reflow.executors.sge import SGEExecutor
from reflow.executors.slurm import SlurmExecutor
from reflow.executors.util import Runner

from ..helpers import Scripted, flags, refused, result

SUDO = ["sudo", "-n", "-u", "jane", "--"]

Make = Callable[..., Executor]
#: How to build each backend: keyword arguments go to the constructor.
MAKE: dict[str, Make] = {
    "slurm": lambda **kw: SlurmExecutor(**{"mode": "sbatch", **kw}),
    "pbs": lambda **kw: PBSExecutor(**{"mode": "qsub", "array_flag": "-J", **kw}),
    "lsf": lambda **kw: LSFExecutor(**{"mode": "bsub", **kw}),
    "sge": lambda **kw: SGEExecutor(**{"mode": "qsub", **kw}),
    "flux": lambda **kw: FluxExecutor(**{"mode": "flux", **kw}),
}
BACKENDS = list(MAKE)

#: What each scheduler prints when it accepts a job.
SUBMITTED = {
    "slurm": "123",
    "pbs": "123.server",
    "lsf": "Job <123> is submitted to queue <normal>.",
    "sge": 'Your job 123 ("demo") has been submitted',
    "flux": "ƒ123",
}


def make(name: str, runner: Runner | None = None, **kwargs: Any) -> Executor:
    """Backend *name*, answering through *runner*."""
    return MAKE[name](runner=runner, **kwargs)


def demo() -> JobResources:
    return JobResources(
        job_name="demo",
        output_path=Path("/home/jane/out.log"),
        submit_options={"account": "bb1234"},
    )


# --- the same request, written for each scheduler ------------------------------

RESOURCES = JobResources(
    job_name="run",
    cpus=4,
    time_limit="1-00:00:00",
    mem="8G",
    output_path=Path("logs/out.txt"),
    workdir=Path("/work/ab1234/run"),
    submit_options={"queue": "compute", "account": "ab1234"},
)
COMMAND = ["model", "--steps", "10"]


def build(name: str) -> list[str]:
    return make(name).build_submit(RESOURCES, COMMAND)


def test_slurm_writes_its_own_forms() -> None:
    cmd = build("slurm")
    assert flags(cmd, "--chdir") == ["/work/ab1234/run"]
    assert flags(cmd, "--time") == ["1-00:00:00"]
    assert flags(cmd, "--mem") == ["8G"]
    assert flags(cmd, "--partition") == ["compute"]
    assert flags(cmd, "--output") == ["logs/out.txt"]  # Slurm: from --chdir


def test_pbs_changes_into_the_workdir_itself() -> None:
    cmd = build("pbs")
    assert "walltime=24:00:00" in cmd and "mem=8gb" in cmd and "ncpus=4" in cmd
    assert flags(cmd, "-q") == ["compute"] and flags(cmd, "-A") == ["ab1234"]
    assert flags(cmd, "-o") == ["/work/ab1234/run/logs/out.txt"]
    tail = cmd[cmd.index("--") + 1 :]
    assert tail[:4] == ["/bin/sh", "-c", 'cd "$1" && shift && exec "$@"', "sh"]
    assert tail[4:] == ["/work/ab1234/run", *COMMAND]


def test_pbs_without_a_workdir_runs_the_command_directly() -> None:
    plain = JobResources(job_name="run", time_limit="30", mem="500M")
    cmd = make("pbs").build_submit(plain, COMMAND)
    assert cmd[cmd.index("--") + 1 :] == COMMAND
    assert "walltime=00:30:00" in cmd and "mem=500mb" in cmd


def test_lsf() -> None:
    cmd = build("lsf")
    assert flags(cmd, "-W") == ["24:00"] and flags(cmd, "-M") == ["8GB"]
    assert flags(cmd, "-cwd") == ["/work/ab1234/run"] and flags(cmd, "-q") == [
        "compute"
    ]
    assert flags(cmd, "-o") == ["/work/ab1234/run/logs/out.txt"]


def test_sge() -> None:
    cmd = build("sge")
    assert "h_rt=24:00:00" in cmd and "h_vmem=2G" in cmd  # per slot
    assert flags(cmd, "-wd") == ["/work/ab1234/run"] and "-cwd" not in cmd
    assert cmd[cmd.index("-pe") : cmd.index("-pe") + 3] == ["-pe", "smp", "4"]
    assert flags(cmd, "-o") == ["/work/ab1234/run/logs/out.txt"]


def test_flux() -> None:
    cmd = build("flux")
    assert flags(cmd, "-t") == ["86400s"] and "--cwd=/work/ab1234/run" in cmd
    assert cmd[-3:] == COMMAND


# --- options every backend writes its own way --------------------------------------

#: Per backend: queue flag, account flag (or "bank" for Flux's setattr),
#: output and error flags.
FLAGS = {
    "slurm": ("--partition", "--account", "--output", "--error"),
    "pbs": ("-q", "-A", "-o", "-e"),
    "lsf": ("-q", "-G", "-o", "-e"),
    "sge": ("-q", "-A", "-o", "-e"),
    "flux": ("--queue", "bank", "--output", "--error"),
}


@pytest.mark.parametrize("name", BACKENDS)
class TestOptions:
    def submit(self, name: str, **options: Any) -> list[str]:
        resources = JobResources(job_name="test", submit_options=options)
        return make(name).build_submit(resources, ["echo"])

    def test_queue_by_either_name_native_wins(self, name: str) -> None:
        queue = FLAGS[name][0]
        assert flags(self.submit(name, queue="batch"), queue) == ["batch"]
        assert flags(self.submit(name, partition="batch"), queue) == ["batch"]
        native = "partition" if name == "slurm" else "queue"
        alias = "queue" if name == "slurm" else "partition"
        both = self.submit(name, **{native: "gpu", alias: "other"})
        assert flags(both, queue) == ["gpu"]
        assert "--queue" not in both or name == "flux"
        assert "--partition" not in both or name == "slurm"

    def test_account(self, name: str) -> None:
        cmd = self.submit(name, account="proj")
        if name == "flux":
            assert [c for c in cmd if "system.bank" in c] == [
                "--setattr=system.bank=proj"
            ]
        else:
            assert flags(cmd, FLAGS[name][1]) == ["proj"]

    def test_output_and_error(self, name: str, tmp_path: Path) -> None:
        resources = JobResources(
            job_name="t", output_path=tmp_path / "o", error_path=tmp_path / "e"
        )
        cmd = make(name).build_submit(resources, ["echo"])
        assert flags(cmd, FLAGS[name][2]) == [str(tmp_path / "o")]
        assert flags(cmd, FLAGS[name][3]) == [str(tmp_path / "e")]

    def test_internal_keys_are_not_written(self, name: str) -> None:
        commands = {
            "slurm": "sbatch",
            "pbs": "qsub",
            "lsf": "bsub",
            "sge": "qsub",
            "flux": "flux",
        }
        command = commands[name]
        cmd = self.submit(name, python="/usr/bin/python", **{command: "/x"})
        assert not any(part.lstrip("-") in ("python", command) for part in cmd[1:])
        assert {"python", "mode"} <= type(make(name))._internal_keys


@pytest.mark.parametrize("name", ["lsf", "sge"])
def test_single_dash_options(name: str) -> None:
    """bsub and Grid Engine's qsub take every option with one dash."""
    options = {"R": "span[hosts=1]", "app": "big", "x": True, "P": ["a", "b"]}
    cmd = make(name).build_submit(
        JobResources(job_name="r", submit_options=options), ["c"]
    )
    assert flags(cmd, "-R") == ["span[hosts=1]"] and flags(cmd, "-app") == ["big"]
    assert "-x" in cmd and cmd.count("-P") == 2
    assert not any(part.startswith("--") for part in cmd)


# --- dependencies, arrays, configuration ------------------------------------------

DEPENDENCY = {
    "slurm": {"dependency": "afterany:100:200"},
    "pbs": {"depend": "afterany:100:200"},
    "lsf": {"dependency_expr": "ended(100) && ended(200)"},
    "sge": {"hold_jid": "100,200"},
    "flux": {"dependency": ["afterany:100", "afterany:200"]},
}
#: How the dependency reaches the submit command.
DEPENDS = {
    "slurm": ("--dependency", "afterany:100:200"),
    "pbs": ("-W", "depend=afterany:100:200"),
    "lsf": ("-w", "ended(100) && ended(200)"),
    "sge": ("-hold_jid", "100,200"),
}
ARRAY_VARIABLE = {
    "slurm": "SLURM_ARRAY_TASK_ID",
    "pbs": "PBS_ARRAY_INDEX",
    "lsf": "LSB_JOBINDEX",
    "sge": "SGE_TASK_ID",
    "flux": "FLUX_JOB_CC",
}
#: The environment variable naming the submit command, and its attribute.
COMMAND_VARIABLE = {
    "slurm": ("REFLOW_SBATCH", "sbatch"),
    "pbs": ("REFLOW_QSUB", "qsub"),
    "lsf": ("REFLOW_BSUB", "bsub"),
    "sge": ("REFLOW_QSUB", "qsub"),
    "flux": ("REFLOW_FLUX", "flux"),
}
EXECUTOR = {
    "slurm": SlurmExecutor,
    "pbs": PBSExecutor,
    "lsf": LSFExecutor,
    "sge": SGEExecutor,
    "flux": FluxExecutor,
}


@pytest.mark.parametrize("name", BACKENDS)
def test_dependencies(name: str) -> None:
    executor = make(name)
    assert executor.dependency_options(["100", "200"]) == DEPENDENCY[name]
    if name in DEPENDS:
        resources = JobResources(job_name="t", submit_options=DEPENDENCY[name])
        flag, value = DEPENDS[name]
        assert flags(executor.build_submit(resources, ["echo"]), flag) == [value]


def test_array_variables_are_distinct() -> None:
    variables = [EXECUTOR[name].array_index_env_var for name in BACKENDS]
    assert variables == [ARRAY_VARIABLE[name] for name in BACKENDS]
    assert len(set(variables)) == len(variables)


@pytest.mark.parametrize("name", BACKENDS)
def test_from_environment(name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    variable, attribute = COMMAND_VARIABLE[name]
    monkeypatch.setenv("REFLOW_MODE", "dry-run")
    monkeypatch.setenv(variable, "/custom/cmd")
    if name == "pbs":
        monkeypatch.setattr(
            "reflow.executors.pbs.run_cmd", Scripted(result("pbs_version"))
        )
    executor = EXECUTOR[name].from_environment()
    assert executor.mode == "dry-run"  # type: ignore[attr-defined]
    assert getattr(executor, attribute) == "/custom/cmd"


# --- dry runs ----------------------------------------------------------------------


@pytest.mark.parametrize("name", BACKENDS)
def test_dry_run_runs_nothing(name: str, caplog: pytest.LogCaptureFixture) -> None:
    runner = Scripted()
    executor = make(name, runner, mode="dry-run").with_prefix(SUDO)
    with caplog.at_level(logging.INFO):
        assert executor.submit(demo(), ["true"]) == "DRYRUN"
    executor.cancel("DRYRUN")
    assert executor.job_state("DRYRUN") is None
    assert executor.job_status("DRYRUN").status is JobStatus.ENDED
    assert runner.calls == []
    assert "sudo -n -u jane --" in caplog.text


# --- running commands: the runner and the prefix -----------------------------------


@pytest.mark.parametrize("name", BACKENDS)
class TestRunner:
    def test_submit_runs_build_submit_behind_the_prefix(self, name: str) -> None:
        runner = Scripted(result(SUBMITTED[name]))
        executor = make(name, runner).with_prefix(SUDO)
        command = ["/sw/bin/plugin-runner", "--run", "42"]
        assert executor.submit(demo(), command).lstrip("ƒ") == "123"
        assert runner.calls[0] == (
            [*SUDO, *executor.build_submit(demo(), command)],
            True,
        )

    def test_every_command_gets_the_prefix(self, name: str) -> None:
        runner = Scripted()
        executor = make(name, runner).with_prefix(SUDO)
        executor.cancel("123")
        executor.job_status("123")
        executor.job_states("123")
        executor.job_state("123")
        assert runner.calls and all(c[: len(SUDO)] == SUDO for c in runner.commands)

    def test_without_a_prefix_nothing_is_added(self, name: str) -> None:
        runner = Scripted(result(SUBMITTED[name]))
        executor = make(name, runner)
        executor.submit(demo(), ["true"])
        assert runner.commands[0] == executor.build_submit(demo(), ["true"])

    def test_the_runner_replaces_run_cmd(self, name: str) -> None:
        executor = make(name, Scripted(result(SUBMITTED[name])))
        module = type(executor).__module__
        with patch(f"{module}.run_cmd", side_effect=AssertionError("not used")):
            executor.submit(demo(), ["true"])
            executor.cancel("123")
            executor.job_status("123")

    def test_patching_run_cmd_still_works(self, name: str) -> None:
        """Without a runner, each backend's module-level run_cmd is used."""
        executor = make(name)
        module = type(executor).__module__
        with patch(f"{module}.run_cmd", return_value=result(SUBMITTED[name])) as run:
            assert executor.submit(demo(), ["true"]).lstrip("ƒ") == "123"
        assert run.called

    def test_a_refused_command_never_reads_as_ended(self, name: str) -> None:
        runner = Scripted(result(stderr="sudo: a password is required", code=1))
        executor = make(name, runner).with_prefix(SUDO)
        with pytest.raises(type(refused())):
            executor.cancel("123")
        assert executor.job_status("123").status is JobStatus.UNKNOWN
        assert executor.job_states("123").overall().status is JobStatus.UNKNOWN
        with pytest.raises(type(refused())):
            executor.submit(demo(), ["true"])


def test_local_runs_the_command_behind_the_prefix() -> None:
    runner = Scripted()
    executor = LocalExecutor(runner=runner, prefix=SUDO)
    executor.submit(demo(), ["echo", "hi"])
    assert runner.calls == [([*SUDO, "echo", "hi"], False)]
    assert executor.build_submit(demo(), ["echo", "hi"]) == ["echo", "hi"]


# --- cancelling ----------------------------------------------------------------

CANCEL = {
    "slurm": ["scancel", "7"],
    "pbs": ["qdel", "7"],
    "lsf": ["bkill", "7"],
    "sge": ["qdel", "7"],
    "flux": ["flux", "cancel", "7"],
}
#: What each scheduler says when the job has already ended or is unknown.
GONE = [
    ("slurm", "scancel: error: Kill job error on job id 7: Invalid job id specified"),
    ("slurm", "Job/step already completing or completed"),
    ("pbs", "qdel: Job has finished 7.server"),
    ("pbs", "qdel: Unknown Job Id 7.server"),
    ("lsf", "Job <7>: Job has already finished"),
    ("lsf", "Job <7> is not found"),
    ("sge", 'denied: job "7" does not exist'),
    ("flux", "flux-cancel: ƒ7: job is inactive"),
    ("flux", "flux-cancel: ƒ7: unknown job id"),
]
#: What each scheduler says when the job is someone else's.
REFUSED = {
    "slurm": "scancel: error: Kill job error on job id 7: Access/permission denied",
    "pbs": "qdel: Unauthorized Request 7.server",
    "lsf": "Job <7>: User permission denied",
    "sge": 'joe - you do not have the necessary privileges to delete the job "7"',
    "flux": "flux-cancel: ƒ7: guests can only raise exceptions on their own jobs",
}


@pytest.mark.parametrize("name", BACKENDS)
def test_cancel_runs_the_cancel_command(name: str) -> None:
    runner = Scripted()
    make(name, runner).cancel("7")
    assert runner.commands == [CANCEL[name]]


@pytest.mark.parametrize(("name", "message"), GONE)
def test_cancelling_a_gone_job_is_fine(name: str, message: str) -> None:
    make(name, Scripted(result(stderr=message, code=1))).cancel("7")


@pytest.mark.parametrize("name", BACKENDS)
def test_a_refusal_raises(name: str) -> None:
    executor = make(name, Scripted(result(stderr=REFUSED[name], code=1)))
    with pytest.raises(type(refused()), match="(?i)denied|unauthorized|privileges|own"):
        executor.cancel("7")


@pytest.mark.parametrize("name", ["slurm", "pbs", "lsf", "sge"])
def test_cancel_many_logs_refusals_and_goes_on(
    name: str, caplog: pytest.LogCaptureFixture
) -> None:
    runner = Scripted(result(stderr=REFUSED[name], code=1), result())
    make(name, runner).cancel_many(["7", "8"])
    assert len(runner.calls) == 2
    assert "cancelling job 7 failed" in caplog.text
