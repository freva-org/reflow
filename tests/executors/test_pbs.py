"""PBS (PBS Pro, OpenPBS, Torque): qsub, qdel and qstat."""

from __future__ import annotations

import pytest

from reflow.executors import ElementState, JobResources, JobStatus
from reflow.executors.pbs import (
    PBSExecutor,
    _detect_pbs_variant,
    _render_pbs_option,
    pbs_job_state,
    qstat_attributes,
)

from ..helpers import Scripted, flags, refused, result

Q, R, E, U = JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.ENDED, JobStatus.UNKNOWN
SUDO = ["sudo", "-n", "-u", "jane", "--"]


def pbs(*answers: object) -> tuple[PBSExecutor, Scripted]:
    runner = Scripted(*answers)  # type: ignore[arg-type]
    return PBSExecutor(mode="qsub", array_flag="-J", runner=runner), runner


# --- the submit command --------------------------------------------------------


class TestQsub:
    def test_resources(self) -> None:
        resources = JobResources(
            job_name="myjob", cpus=4, time_limit="01:00:00", mem="8G"
        )
        cmd = PBSExecutor(mode="dry-run", array_flag="-J").build_submit(
            resources, ["python", "worker.py"]
        )
        assert cmd[0] == "qsub" and flags(cmd, "-N") == ["myjob"]
        assert flags(cmd, "-l") == ["ncpus=4", "walltime=01:00:00", "mem=8gb"]
        assert cmd[cmd.index("--") + 1 :] == ["python", "worker.py"]

    @pytest.mark.parametrize("flag", ["-J", "-t"])
    def test_array_flag_pro_or_torque(self, flag: str) -> None:
        cmd = PBSExecutor(mode="dry-run", array_flag=flag).build_submit(
            JobResources(job_name="arr", array="0-9"), ["echo"]
        )
        assert flags(cmd, flag) == ["0-9"]

    @pytest.mark.parametrize(
        ("key", "value", "written"),
        [
            ("p", 10, ["-p", "10"]),
            ("V", True, ["-V"]),
            ("place", "scatter", ["-l", "place=scatter"]),
            ("ngpus", 2, ["-l", "ngpus=2"]),
            ("m", None, []),
            ("r", False, []),
        ],
    )
    def test_options_letters_or_resources(
        self, key: str, value: object, written: list[str]
    ) -> None:
        assert _render_pbs_option(key, value) == written


def test_submit_keeps_the_number_of_the_id() -> None:
    executor, _ = pbs(result("12345.server"))
    assert executor.submit(JobResources(job_name="test"), ["python", "w.py"]) == "12345"


# --- PBS Pro and OpenPBS, or Torque --------------------------------------------


@pytest.mark.parametrize(
    ("answer", "flag"),
    [
        (result("PBS Pro 22.05"), "-J"),
        (result("OpenPBS 23.06"), "-J"),
        (result("pbs_version = 23.06.06"), "-J"),
        (result("pbs_version = 2022.1.0"), "-J"),
        (result("Version: 6.1.3"), "-t"),  # Torque
        (refused(), "-J"),
        (FileNotFoundError(), "-J"),
    ],
)
def test_variant(answer: object, flag: str) -> None:
    assert _detect_pbs_variant("qstat", Scripted(answer)) == flag  # type: ignore[arg-type]
    assert PBSExecutor(runner=Scripted(answer)).array_flag == flag  # type: ignore[arg-type]


def test_variant_is_asked_once_through_the_runner_and_prefix() -> None:
    runner = Scripted(result("Torque 6.1"))
    executor = PBSExecutor(runner=runner, prefix=SUDO)
    assert executor.array_flag == "-t"
    assert runner.commands == [[*SUDO, "qstat", "--version"]]
    assert executor.with_prefix([]).array_flag == "-t" and len(runner.calls) == 1


# --- job_state: the scheduler's word -------------------------------------------


@pytest.mark.parametrize(
    ("answer", "state"),
    [
        (result("Job Id: 12345\n    job_state = R\n"), "RUNNING"),
        (result("job_state = Q"), "PENDING"),
        (result("job_state = F"), "COMPLETED"),
        (result("job_state = X"), "X"),
        (result("no state here"), None),
        (refused(), None),
        (FileNotFoundError(), None),
    ],
)
def test_job_state(answer: object, state: str | None) -> None:
    assert pbs(answer)[0].job_state("12345") == state


# --- job_status: the live queue ------------------------------------------------


class TestJobStatus:
    @pytest.mark.parametrize(
        ("code", "expected"),
        [("Q", Q), ("H", Q), ("R", R), ("B", R), ("F", E), ("C", E)],
    )
    def test_states(self, code: str, expected: JobStatus) -> None:
        executor, _ = pbs(result(f"Job Id: 7\n    job_state = {code}\n"))
        assert executor.job_status("7[]").status is expected

    @pytest.mark.parametrize(
        "stderr",
        ["qstat: Unknown Job Id 7.srv", "qstat: 7.srv Job has finished, use -x or -H"],
    )
    def test_gone_has_ended(self, stderr: str) -> None:
        assert pbs(result(stderr=stderr, code=153))[0].job_status("7").status is E

    @pytest.mark.parametrize(
        "answer",
        [
            result(stderr="Connection refused", code=15010),
            result("no state"),
            OSError(),
        ],
    )
    def test_no_answer_is_unknown(self, answer: object) -> None:
        assert pbs(answer)[0].job_status("7").status is U


# --- job_states: how a job stands, or how it ended -------------------------------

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
        ({"job_state": "Q"}, Q, "QUEUED"),
        (
            {"job_state": "Q", "comment": "Not Running: Insufficient ncpus"},
            Q,
            "Not Running: Insufficient ncpus",
        ),
        ({"job_state": "H"}, Q, "HELD"),
        ({"job_state": "R"}, R, "RUNNING"),
        ({"job_state": "E"}, R, "EXITING"),
        ({"job_state": "F", "Exit_status": "0"}, E, "COMPLETED"),
        ({"job_state": "F", "Exit_status": "3"}, E, "FAILED"),
        ({"job_state": "F", "Exit_status": "-29"}, E, "TIMEOUT"),
        ({"job_state": "F", "Exit_status": "-27"}, E, "OUT_OF_MEMORY"),
        (
            {"job_state": "F", "Exit_status": "271", "comment": "Job deleted by jane"},
            E,
            "CANCELLED",
        ),
        ({"job_state": "F", "Exit_status": "271"}, E, "FAILED"),
        (
            {"job_state": "F", "comment": "Job deleted as result of qdel"},
            E,
            "CANCELLED",
        ),
        ({"job_state": "F"}, E, ""),
        # Deleted: substate 91, whether it had run (exit 271) or not.
        ({"job_state": "F", "substate": "91", "Exit_status": "271"}, E, "CANCELLED"),
        ({"job_state": "F", "substate": "91"}, E, "CANCELLED"),
        ({"job_state": "F", "substate": "93", "Exit_status": "-29"}, E, "TIMEOUT"),
        ({"job_state": "X", "Exit_status": "0"}, E, "COMPLETED"),
        ({"job_state": "Z"}, U, "Z"),
    ],
)
def test_outcomes(attributes: dict[str, str], status: JobStatus, reason: str) -> None:
    assert pbs_job_state(attributes) == ElementState(status, reason)


class TestJobStates:
    def test_asks_with_history(self) -> None:
        executor, runner = pbs(result(QSTAT_FINISHED.format(status=0)))
        assert executor.job_states("42").overall() == ElementState(E, "COMPLETED")
        assert runner.commands == [["qstat", "-f", "-x", "42"]]

    def test_a_job_the_server_forgot_has_ended(self) -> None:
        executor, _ = pbs(result(stderr="qstat: Unknown Job Id 42.pbs", code=153))
        assert executor.job_states("42").overall() == ElementState(E)

    @pytest.mark.parametrize(
        "answer", [result(stderr="Connection refused", code=15010), OSError("no qstat")]
    )
    def test_no_answer_is_unknown(self, answer: object) -> None:
        assert pbs(answer)[0].job_states("42").get(0).status is U

    def test_dry_run_asks_nothing(self) -> None:
        executor, runner = pbs()
        executor.job_states("DRYRUN")
        assert runner.calls == []
