"""One request, every scheduler: limits, work directory, options, outcomes."""

from __future__ import annotations

from pathlib import Path

import pytest

from reflow.executors import ElementState, Executor, JobResources, JobStatus
from reflow.executors.flux import FluxExecutor
from reflow.executors.lsf import LSFExecutor, lsf_job_state
from reflow.executors.pbs import (
    PBSExecutor,
    _render_pbs_option,
    pbs_job_state,
    qstat_attributes,
)
from reflow.executors.sge import SGEExecutor, qacct_fields, sge_outcome
from reflow.executors.slurm import SlurmExecutor
from reflow.executors.units import (
    hms,
    hours_minutes,
    memory_in,
    memory_kib,
    memory_mib,
    seconds,
)
from reflow.executors.util import CommandResult, ExecutorError


def result(stdout: str = "", stderr: str = "", code: int = 0) -> CommandResult:
    return CommandResult(cmd=[], stdout=stdout, stderr=stderr, returncode=code)


class Scripted:
    """A runner that answers each command with the next scripted result."""

    def __init__(self, *answers: CommandResult) -> None:
        self.answers = list(answers)
        self.calls: list[list[str]] = []

    def __call__(self, cmd: list[str], *, check: bool = True) -> CommandResult:
        self.calls.append(cmd)
        answer = self.answers.pop(0)
        if check and answer.returncode != 0:
            raise ExecutorError(answer)
        return answer


# --- units ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("mem", "kib"),
    [
        ("4G", 4 * 1024**2),
        ("500M", 500 * 1024),
        ("500", 500 * 1024),
        ("1T", 1024**3),
        ("64K", 64),
        ("2g", 2 * 1024**2),
        ("8GB", 8 * 1024**2),
    ],
)
def test_memory(mem: str, kib: int) -> None:
    assert memory_kib(mem) == kib


@pytest.mark.parametrize("bad", ["", "4X", "-1G", "1.5G", "G"])
def test_bad_memory(bad: str) -> None:
    with pytest.raises(ValueError, match="memory"):
        memory_kib(bad)


def test_memory_rounds_up() -> None:
    assert memory_mib("1K") == 1
    assert memory_in("1500M", {"K": 1, "M": 1024, "G": 1024**2}) == "1500M"
    assert memory_in("1G", {"M": 1024, "G": 1024**2}, per=3) == "342M"


@pytest.mark.parametrize(
    ("time", "secs"),
    [
        ("30", 1800),
        ("10:30", 630),
        ("02:00:00", 7200),
        ("1-12", 129600),
        ("1-12:30", 131400),
        ("2-00:00:01", 172801),
        ("0", 0),
    ],
)
def test_seconds(time: str, secs: int) -> None:
    assert seconds(time) == secs


@pytest.mark.parametrize("bad", ["", "1h", "1:2:3:4", "-5", "a-1"])
def test_bad_time(bad: str) -> None:
    with pytest.raises(ValueError, match="time"):
        seconds(bad)


def test_time_forms() -> None:
    assert hms("1-12:00:00") == "36:00:00"
    assert hours_minutes("00:00:30") == "0:01"
    assert hours_minutes("90") == "1:30"


# --- one request, rendered for each scheduler --------------------------------------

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


def build(executor: Executor) -> list[str]:
    return executor.build_submit(RESOURCES, COMMAND)


def test_slurm() -> None:
    cmd = build(SlurmExecutor(mode="sbatch"))
    assert cmd[cmd.index("--chdir") + 1] == "/work/ab1234/run"
    assert cmd[cmd.index("--time") + 1] == "1-00:00:00"  # Slurm's own forms
    assert cmd[cmd.index("--mem") + 1] == "8G"
    assert cmd[cmd.index("--partition") + 1] == "compute"
    assert cmd[cmd.index("--output") + 1] == "logs/out.txt"  # Slurm: from --chdir


def test_pbs() -> None:
    cmd = build(PBSExecutor(mode="qsub", array_flag="-J"))
    assert "walltime=24:00:00" in cmd and "mem=8gb" in cmd and "ncpus=4" in cmd
    assert cmd[cmd.index("-q") + 1] == "compute"
    assert cmd[cmd.index("-A") + 1] == "ab1234"
    assert cmd[cmd.index("-o") + 1] == "/work/ab1234/run/logs/out.txt"
    # The job changes into its directory itself, then runs the command as given.
    tail = cmd[cmd.index("--") + 1 :]
    assert tail[:4] == ["/bin/sh", "-c", 'cd "$1" && shift && exec "$@"', "sh"]
    assert tail[4:] == ["/work/ab1234/run", *COMMAND]


def test_pbs_without_workdir_runs_the_command_directly() -> None:
    plain = JobResources(job_name="run", time_limit="30", mem="500M")
    cmd = PBSExecutor(mode="qsub", array_flag="-J").build_submit(plain, COMMAND)
    assert cmd[cmd.index("--") + 1 :] == COMMAND
    assert "walltime=00:30:00" in cmd and "mem=500mb" in cmd


@pytest.mark.parametrize(
    ("key", "value", "flags"),
    [
        ("p", 10, ["-p", "10"]),
        ("V", True, ["-V"]),
        ("place", "scatter", ["-l", "place=scatter"]),
        ("ngpus", 2, ["-l", "ngpus=2"]),
        ("m", None, []),
        ("r", False, []),
    ],
)
def test_pbs_options(key: str, value: object, flags: list[str]) -> None:
    assert _render_pbs_option(key, value) == flags


def test_lsf() -> None:
    cmd = build(LSFExecutor(mode="bsub"))
    assert cmd[cmd.index("-W") + 1] == "24:00"
    assert cmd[cmd.index("-M") + 1] == "8GB"
    assert cmd[cmd.index("-cwd") + 1] == "/work/ab1234/run"
    assert cmd[cmd.index("-q") + 1] == "compute"
    assert cmd[cmd.index("-o") + 1] == "/work/ab1234/run/logs/out.txt"


def test_sge() -> None:
    cmd = build(SGEExecutor(mode="qsub"))
    assert "h_rt=24:00:00" in cmd and "h_vmem=2G" in cmd  # per slot
    assert cmd[cmd.index("-wd") + 1] == "/work/ab1234/run" and "-cwd" not in cmd
    assert cmd[cmd.index("-pe") : cmd.index("-pe") + 3] == ["-pe", "smp", "4"]
    assert cmd[cmd.index("-o") + 1] == "/work/ab1234/run/logs/out.txt"


@pytest.mark.parametrize(
    "executor", [LSFExecutor(mode="bsub"), SGEExecutor(mode="qsub")]
)
def test_single_dash_options(executor: Executor) -> None:
    """bsub and Grid Engine's qsub take every option with one dash."""
    options = {"R": "span[hosts=1]", "app": "big", "x": True, "P": ["a", "b"]}
    plain = JobResources(job_name="run", submit_options=options)
    cmd = executor.build_submit(plain, COMMAND)
    assert cmd[cmd.index("-R") + 1] == "span[hosts=1]"
    assert cmd[cmd.index("-app") + 1] == "big"
    assert "-x" in cmd and cmd.count("-P") == 2
    assert not any(part.startswith("--") for part in cmd)


def test_sge_one_cpu_needs_no_parallel_environment() -> None:
    plain = JobResources(job_name="run", cpus=1, mem="1G")
    cmd = SGEExecutor(mode="qsub").build_submit(plain, COMMAND)
    assert "-pe" not in cmd and "-cwd" in cmd and "h_vmem=1G" in cmd


def test_flux() -> None:
    cmd = build(FluxExecutor(mode="flux"))
    assert cmd[cmd.index("-t") + 1] == "86400s"
    assert "--cwd=/work/ab1234/run" in cmd
    assert cmd[-3:] == COMMAND


# --- how jobs stand and end: PBS --------------------------------------------------

QSTAT_FINISHED = """Job Id: 42.pbs
    Job_Name = run
    job_state = F
    comment = Job run at Tue Dec 15 at 10:00 on (node1:ncpus=4) and fin
\tished
    Exit_status = {status}
"""


def test_qstat_attributes_join_wrapped_lines() -> None:
    attributes = qstat_attributes(QSTAT_FINISHED.format(status=0))
    assert attributes["comment"].endswith("and finished")
    assert attributes["Exit_status"] == "0"


@pytest.mark.parametrize(
    ("attributes", "status", "reason"),
    [
        ({"job_state": "Q"}, JobStatus.QUEUED, "QUEUED"),
        (
            {
                "job_state": "Q",
                "comment": "Not Running: Insufficient amount of resource: ncpus",
            },
            JobStatus.QUEUED,
            "Not Running: Insufficient amount of resource: ncpus",
        ),
        ({"job_state": "H"}, JobStatus.QUEUED, "HELD"),
        ({"job_state": "R"}, JobStatus.RUNNING, "RUNNING"),
        ({"job_state": "E"}, JobStatus.RUNNING, "EXITING"),
        ({"job_state": "F", "Exit_status": "0"}, JobStatus.ENDED, "COMPLETED"),
        ({"job_state": "F", "Exit_status": "3"}, JobStatus.ENDED, "FAILED"),
        ({"job_state": "F", "Exit_status": "-29"}, JobStatus.ENDED, "TIMEOUT"),
        ({"job_state": "F", "Exit_status": "-27"}, JobStatus.ENDED, "OUT_OF_MEMORY"),
        (
            {"job_state": "F", "Exit_status": "271", "comment": "Job deleted by jane"},
            JobStatus.ENDED,
            "CANCELLED",
        ),
        ({"job_state": "F", "Exit_status": "271"}, JobStatus.ENDED, "FAILED"),
        (
            {"job_state": "F", "comment": "Job deleted as result of qdel"},
            JobStatus.ENDED,
            "CANCELLED",
        ),
        ({"job_state": "F"}, JobStatus.ENDED, ""),
        # Deleted: substate 91, whether it had run (exit 271) or not.
        (
            {"job_state": "F", "substate": "91", "Exit_status": "271"},
            JobStatus.ENDED,
            "CANCELLED",
        ),
        ({"job_state": "F", "substate": "91"}, JobStatus.ENDED, "CANCELLED"),
        (
            {"job_state": "F", "substate": "93", "Exit_status": "-29"},
            JobStatus.ENDED,
            "TIMEOUT",
        ),
        ({"job_state": "X", "Exit_status": "0"}, JobStatus.ENDED, "COMPLETED"),
    ],
)
def test_pbs_states(attributes: dict[str, str], status: JobStatus, reason: str) -> None:
    assert pbs_job_state(attributes) == ElementState(status, reason)


def pbs(*answers: CommandResult) -> tuple[PBSExecutor, Scripted]:
    runner = Scripted(*answers)
    return PBSExecutor(mode="qsub", array_flag="-J", runner=runner), runner


def test_pbs_job_states_asks_with_history() -> None:
    executor, runner = pbs(result(QSTAT_FINISHED.format(status=0)))
    assert executor.job_states("42").overall() == ElementState(
        JobStatus.ENDED, "COMPLETED"
    )
    assert runner.calls == [["qstat", "-f", "-x", "42"]]


def test_pbs_job_the_server_forgot_has_ended() -> None:
    executor, _ = pbs(result(stderr="qstat: Unknown Job Id 42.pbs", code=153))
    assert executor.job_states("42").overall() == ElementState(JobStatus.ENDED)


@pytest.mark.parametrize(
    ("version", "flag"),
    [
        ("pbs_version = 23.06.06", "-J"),
        ("pbs_version = 2022.1.0", "-J"),
        ("Version: 6.1.3", "-t"),
    ],
)
def test_pbs_variant(version: str, flag: str) -> None:
    executor = PBSExecutor(mode="qsub", runner=Scripted(result(version)))
    assert executor.array_flag == flag


def test_pbs_unreachable_server_is_unknown() -> None:
    executor, _ = pbs(result(stderr="Connection refused", code=15010))
    assert executor.job_states("42").overall().status is JobStatus.UNKNOWN


# --- LSF -----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("line", "status", "reason"),
    [
        ("PEND|-|-|-", JobStatus.QUEUED, "PEND"),
        (
            "PEND|-|-|Job's requirements not met",
            JobStatus.QUEUED,
            "Job's requirements not met",
        ),
        ("RUN|-|-|-", JobStatus.RUNNING, "RUN"),
        ("DONE|0|-|-", JobStatus.ENDED, "COMPLETED"),
        ("EXIT|1|-|-", JobStatus.ENDED, "FAILED"),
        (
            "EXIT|140|TERM_RUNLIMIT: job killed after reaching LSF run time limit|-",
            JobStatus.ENDED,
            "TIMEOUT",
        ),
        (
            "EXIT|137|TERM_MEMLIMIT: job killed after reaching LSF memory usage limit|-",
            JobStatus.ENDED,
            "OUT_OF_MEMORY",
        ),
        ("EXIT|130|TERM_OWNER: job killed by owner|-", JobStatus.ENDED, "CANCELLED"),
    ],
)
def test_lsf_states(line: str, status: JobStatus, reason: str) -> None:
    assert lsf_job_state(line) == ElementState(status, reason)


def test_lsf_job_states() -> None:
    runner = Scripted(result("DONE|0|-|-\n"))
    executor = LSFExecutor(mode="bsub", runner=runner)
    assert executor.job_states("7").overall().reason == "COMPLETED"
    assert runner.calls[0][:3] == ["bjobs", "-a", "-noheader"]


def test_lsf_job_not_found_has_ended() -> None:
    runner = Scripted(result(stderr="Job <7> is not found", code=255))
    executor = LSFExecutor(mode="bsub", runner=runner)
    assert executor.job_states("7").overall() == ElementState(JobStatus.ENDED)


# --- Grid Engine ----------------------------------------------------------------

QACCT = """==============================================================
qname        all.q
jobnumber    9
failed       {failed}
exit_status  {exit}
deleted_by   {deleted}
"""


@pytest.mark.parametrize(
    ("failed", "exit", "deleted", "reason"),
    [
        ("0", "0", "NONE", "COMPLETED"),
        ("0", "2", "NONE", "FAILED"),
        ("100 : assumedly after job", "137", "jane@login", "CANCELLED"),
        ("100 : assumedly after job", "137", "NONE", "KILLED"),
        (
            "37  : qmaster enforced h_rt, h_cpu, or h_vmem limit",
            "137",
            "NONE",
            "LIMIT_EXCEEDED",
        ),
    ],
)
def test_sge_outcomes(failed: str, exit: str, deleted: str, reason: str) -> None:
    fields = qacct_fields(QACCT.format(failed=failed, exit=exit, deleted=deleted))
    assert sge_outcome(fields) == ElementState(JobStatus.ENDED, reason)


def test_qacct_keeps_the_last_record() -> None:
    text = QACCT.format(failed="0", exit="1", deleted="NONE") + QACCT.format(
        failed="0", exit="0", deleted="NONE"
    )
    assert qacct_fields(text)["exit_status"] == "0"


def test_sge_job_states_live_then_accounting() -> None:
    running = result("job_number: 9\njob_state    1:    r\n")
    gone = result(stderr="Following jobs do not exist: 9", code=1)
    runner = Scripted(
        running, gone, result(QACCT.format(failed="0", exit="0", deleted="NONE"))
    )
    executor = SGEExecutor(mode="qsub", runner=runner, qacct="/opt/sge/bin/qacct")
    assert executor.job_states("9").overall().status is JobStatus.RUNNING
    assert executor.job_states("9").overall().reason == "COMPLETED"
    assert runner.calls[-1] == ["/opt/sge/bin/qacct", "-j", "9"]


def test_sge_without_a_record_yet_has_ended() -> None:
    gone = result(stderr="Following jobs do not exist: 9", code=1)
    runner = Scripted(gone, result(stderr="error: job id 9 not found", code=1))
    executor = SGEExecutor(mode="qsub", runner=runner)
    assert executor.job_states("9").overall() == ElementState(JobStatus.ENDED)
