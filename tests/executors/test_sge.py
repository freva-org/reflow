"""Grid Engine: qsub, qdel, qstat and qacct. Tried against recorded output only."""

from __future__ import annotations

import pytest

from reflow.executors import ElementState, JobResources, JobStatus
from reflow.executors.sge import SGEExecutor, qacct_fields, sge_outcome

from ..helpers import Scripted, flags, refused, result

Q, R, E, U = JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.ENDED, JobStatus.UNKNOWN
GONE = result(stderr="Following jobs do not exist: 9", code=1)


def sge(*answers: object, **kwargs: str) -> tuple[SGEExecutor, Scripted]:
    runner = Scripted(*answers)  # type: ignore[arg-type]
    return SGEExecutor(mode="qsub", runner=runner, **kwargs), runner


# --- the submit command --------------------------------------------------------


class TestQsub:
    def build(self, **resources: object) -> list[str]:
        return SGEExecutor(mode="dry-run").build_submit(
            JobResources(job_name="myjob", **resources),
            ["python", "worker.py"],  # type: ignore[arg-type]
        )

    def test_resources(self) -> None:
        cmd = self.build(cpus=4, time_limit="01:00:00", mem="8G")
        assert cmd[0] == "qsub" and flags(cmd, "-N") == ["myjob"]
        assert cmd[cmd.index("-pe") : cmd.index("-pe") + 3] == ["-pe", "smp", "4"]
        assert flags(cmd, "-l") == ["h_rt=01:00:00", "h_vmem=2G"]  # per slot
        assert "-cwd" in cmd and "-V" in cmd
        assert cmd[-3:] == ["-b", "y", "python worker.py"]  # a binary, not a script

    def test_one_cpu_needs_no_parallel_environment(self) -> None:
        cmd = self.build(cpus=1, mem="1G")
        assert "-pe" not in cmd and "h_vmem=1G" in cmd

    def test_array(self) -> None:
        assert flags(self.build(array="0-9"), "-t") == ["0-9"]

    def test_slurm_style_dependency_becomes_hold_jid(self) -> None:
        cmd = self.build(submit_options={"dependency": "afterany:100:200"})
        assert flags(cmd, "-hold_jid") == ["100,200"]

    def test_qacct_takes_a_path(self) -> None:
        assert "qacct" in SGEExecutor._internal_keys
        assert SGEExecutor(qacct="/opt/sge/bin/qacct").qacct == "/opt/sge/bin/qacct"


@pytest.mark.parametrize(
    ("printed", "job_id"),
    [
        ('Your job 54321 ("test") has been submitted', "54321"),
        ('Your job-array 54321.1-10:1 ("test") has been submitted', "54321"),
        ("unexpected output here", "unexpected"),
    ],
)
def test_submit(printed: str, job_id: str) -> None:
    executor, _ = sge(result(printed))
    assert executor.submit(JobResources(job_name="test"), ["python", "w.py"]) == job_id


# --- job_state: the scheduler's word -------------------------------------------


@pytest.mark.parametrize(
    ("answers", "state"),
    [
        ([result("job_state         1: r\n")], "RUNNING"),
        ([result("job_state         1: qw\n")], "PENDING"),
        ([result("job_state         1: E\n")], "FAILED"),  # error, not queued
        ([result("job_state         1: Eqw\n")], "PENDING"),  # error in the queue
        ([result("some output")], "RUNNING"),  # still in qstat: running
        ([refused(), result("exit_status    0\n")], "COMPLETED"),  # from qacct
        ([refused(), result("exit_status    1\n")], "FAILED"),
        ([refused(), result("owner    user\n")], "COMPLETED"),
        ([refused(), refused()], None),
        ([FileNotFoundError()], None),
    ],
)
def test_job_state(answers: list[object], state: str | None) -> None:
    assert sge(*answers)[0].job_state("54321") == state


# --- job_status: the live queue ------------------------------------------------


class TestJobStatus:
    def test_a_running_task(self) -> None:
        text = "job_number: 5\njob_state    1:    qw\njob_state    2:    r\n"
        assert sge(result(text))[0].job_status("5").status is R

    def test_listed_without_a_state_is_queued(self) -> None:
        assert sge(result("job_number: 5\n"))[0].job_status("5").status is Q

    def test_gone_has_ended(self) -> None:
        gone = result("Following jobs do not exist: \n5", code=1)
        assert sge(gone)[0].job_status("5").status is E

    @pytest.mark.parametrize(
        "answer",
        [result(stderr="error: commlib error: can't connect", code=1), OSError()],
    )
    def test_no_answer_is_unknown(self, answer: object) -> None:
        assert sge(answer)[0].job_status("5").status is U


# --- job_states: how a job stands, or how it ended -------------------------------

QACCT = """==============================================================
qname        all.q
jobnumber    9
failed       {failed}
exit_status  {exit}
deleted_by   {deleted}
"""


@pytest.mark.parametrize(
    ("failed", "exit_status", "deleted", "reason"),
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
def test_outcomes(failed: str, exit_status: str, deleted: str, reason: str) -> None:
    fields = qacct_fields(
        QACCT.format(failed=failed, exit=exit_status, deleted=deleted)
    )
    assert sge_outcome(fields) == ElementState(E, reason)


def test_qacct_keeps_the_last_record() -> None:
    first = QACCT.format(failed="0", exit="1", deleted="NONE")
    last = QACCT.format(failed="0", exit="0", deleted="NONE")
    assert qacct_fields(first + last)["exit_status"] == "0"


class TestJobStates:
    def test_live_then_accounting(self) -> None:
        running = result("job_number: 9\njob_state    1:    r\n")
        done = result(QACCT.format(failed="0", exit="0", deleted="NONE"))
        executor, runner = sge(running, GONE, done, qacct="/opt/sge/bin/qacct")
        assert executor.job_states("9").overall().status is R
        assert executor.job_states("9").overall().reason == "COMPLETED"
        assert runner.commands[-1] == ["/opt/sge/bin/qacct", "-j", "9"]

    @pytest.mark.parametrize(
        "accounting", [result(stderr="error: job id 9 not found", code=1), OSError()]
    )
    def test_ended_without_a_record_yet(self, accounting: object) -> None:
        executor, _ = sge(GONE, accounting)
        assert executor.job_states("9").overall() == ElementState(E)

    def test_no_answer_is_unknown(self) -> None:
        executor, _ = sge(result(stderr="commlib error", code=1))
        assert executor.job_states("9").get(0).status is U

    def test_dry_run_asks_nothing(self) -> None:
        executor, runner = sge()
        executor.job_states("DRYRUN")
        assert runner.calls == []
