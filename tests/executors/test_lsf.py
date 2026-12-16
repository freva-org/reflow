"""LSF: bsub, bkill and bjobs. Tried against recorded output only."""

from __future__ import annotations

import pytest

from reflow.executors import ElementState, JobResources, JobStatus
from reflow.executors.lsf import LSFExecutor, lsf_job_state

from ..helpers import Scripted, flags, refused, result

Q, R, E, U = JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.ENDED, JobStatus.UNKNOWN


def lsf(*answers: object) -> tuple[LSFExecutor, Scripted]:
    runner = Scripted(*answers)  # type: ignore[arg-type]
    return LSFExecutor(mode="bsub", runner=runner), runner


# --- the submit command --------------------------------------------------------


class TestBsub:
    def test_resources(self) -> None:
        resources = JobResources(
            job_name="myjob", cpus=4, time_limit="01:00:00", mem="8G"
        )
        cmd = LSFExecutor(mode="dry-run").build_submit(
            resources, ["python", "worker.py"]
        )
        assert cmd[0] == "bsub" and flags(cmd, "-J") == ["myjob"]
        assert flags(cmd, "-n") == ["4"]
        assert flags(cmd, "-W") == ["1:00"]  # H:MM
        assert flags(cmd, "-M") == ["8GB"]  # an explicit unit
        assert cmd[-1] == "python worker.py"  # one string, run by the shell

    def test_array_in_the_job_name(self) -> None:
        cmd = LSFExecutor(mode="dry-run").build_submit(
            JobResources(job_name="arr", array="0-9"), ["echo"]
        )
        assert flags(cmd, "-J") == ["arr[0-9]"]


@pytest.mark.parametrize(
    ("printed", "job_id"),
    [
        ("Job <67890> is submitted to queue <normal>.", "67890"),
        ("something unexpected", "something unexpected"),
    ],
)
def test_submit(printed: str, job_id: str) -> None:
    executor, _ = lsf(result(printed))
    assert executor.submit(JobResources(job_name="test"), ["python", "w.py"]) == job_id


# --- job_state: the scheduler's word -------------------------------------------


@pytest.mark.parametrize(
    ("answer", "state"),
    [
        (result("RUN"), "RUNNING"),
        (result("DONE"), "COMPLETED"),
        (result("EXIT"), "FAILED"),
        (result(""), None),
        (refused(), None),
        (FileNotFoundError(), None),
    ],
)
def test_job_state(answer: object, state: str | None) -> None:
    assert lsf(answer)[0].job_state("67890") == state


# --- job_status: the live queue ------------------------------------------------


class TestJobStatus:
    def test_array_elements(self) -> None:
        assert lsf(result("DONE\nPEND\nEXIT"))[0].job_status("9").status is Q
        assert lsf(result("DONE\nEXIT"))[0].job_status("9").status is E

    def test_not_found_has_ended(self) -> None:
        gone = result(stderr="Job <9> is not found", code=255)
        assert lsf(gone)[0].job_status("9").status is E

    @pytest.mark.parametrize(
        "answer", [result(stderr="LSF is down. Please wait ...", code=255), OSError()]
    )
    def test_no_answer_is_unknown(self, answer: object) -> None:
        assert lsf(answer)[0].job_status("9").status is U


# --- job_states: how a job stands, or how it ended -------------------------------


@pytest.mark.parametrize(
    ("line", "status", "reason"),
    [
        ("PEND|-|-|-", Q, "PEND"),
        ("PEND|-|-|Job's requirements not met", Q, "Job's requirements not met"),
        ("RUN|-|-|-", R, "RUN"),
        ("DONE|0|-|-", E, "COMPLETED"),
        ("EXIT|1|-|-", E, "FAILED"),
        (
            "EXIT|140|TERM_RUNLIMIT: job killed after reaching LSF run time limit|-",
            E,
            "TIMEOUT",
        ),
        (
            "EXIT|137|TERM_MEMLIMIT: job killed after reaching LSF memory usage limit|-",
            E,
            "OUT_OF_MEMORY",
        ),
        ("EXIT|130|TERM_OWNER: job killed by owner|-", E, "CANCELLED"),
        ("WHAT|-|-|-", U, "WHAT"),
    ],
)
def test_outcomes(line: str, status: JobStatus, reason: str) -> None:
    assert lsf_job_state(line) == ElementState(status, reason)


class TestJobStates:
    def test_asks_bjobs_with_finished_jobs(self) -> None:
        executor, runner = lsf(result("DONE|0|-|-\n"))
        assert executor.job_states("7").overall().reason == "COMPLETED"
        assert runner.commands[0][:3] == ["bjobs", "-a", "-noheader"]

    def test_not_found_has_ended(self) -> None:
        gone = result(stderr="Job <7> is not found", code=255)
        assert lsf(gone)[0].job_states("7").overall() == ElementState(E)

    @pytest.mark.parametrize(
        "answer", [result(stderr="LSF is down", code=255), OSError("no bjobs")]
    )
    def test_no_answer_is_unknown(self, answer: object) -> None:
        assert lsf(answer)[0].job_states("7").get(0).status is U

    def test_dry_run_asks_nothing(self) -> None:
        executor, runner = lsf()
        executor.job_states("DRYRUN")
        assert runner.calls == []
