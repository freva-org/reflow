"""Slurm: sbatch, scancel, squeue and sacct."""

from __future__ import annotations

import pytest

from reflow import Config
from reflow.executors import ElementState, JobResources, JobStates, JobStatus
from reflow.executors.slurm import (
    SlurmExecutor,
    _expand_indices,
    _normalise_state,
    _parse_job_lines,
)

from ..helpers import Scripted, flags, refused, result

Q, R, E, U = JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.ENDED, JobStatus.UNKNOWN


def slurm(*answers: object) -> tuple[SlurmExecutor, Scripted]:
    runner = Scripted(*answers)  # type: ignore[arg-type]
    return SlurmExecutor(mode="sbatch", runner=runner), runner


# --- the submit command --------------------------------------------------------


class TestSbatch:
    def build(self, **resources: object) -> list[str]:
        return SlurmExecutor(mode="dry-run").build_submit(
            JobResources(job_name="test", **resources),
            ["python", "w.py"],  # type: ignore[arg-type]
        )

    def test_command_runs_wrapped(self) -> None:
        cmd = self.build()
        assert cmd[:2] == ["sbatch", "--parsable"]
        assert flags(cmd, "--wrap") == ["python w.py"]

    def test_array(self) -> None:
        assert flags(self.build(array="0-9%4"), "--array") == ["0-9%4"]

    def test_scheduler_options(self) -> None:
        options = {
            "qos": "debug",
            "exclusive": True,
            "exclude": ["n1", "n2"],
            "mail_user": "user@dkrz.de",
            "mail_type": "FAIL,END",
            "signal": "B:INT@60",
        }
        cmd = self.build(submit_options=options)
        assert flags(cmd, "--qos") == ["debug"] and "--exclusive" in cmd
        assert flags(cmd, "--exclude") == ["n1", "n2"]
        assert flags(cmd, "--mail-user") == ["user@dkrz.de"]
        assert flags(cmd, "--mail-type") == ["FAIL,END"]
        assert flags(cmd, "--signal") == ["B:INT@60"]

    def test_nothing_extra_by_default(self) -> None:
        cmd = self.build()
        assert not {"--mail-user", "--mail-type", "--signal", "--partition"} & set(cmd)

    def test_commands_are_internal_keys(self) -> None:
        assert {"sbatch", "scancel", "sacct"} <= SlurmExecutor._internal_keys

    def test_from_environment_defaults(self) -> None:
        executor = SlurmExecutor.from_environment(Config())
        assert (executor.sbatch, executor.scancel, executor.sacct) == (
            "sbatch",
            "scancel",
            "sacct",
        )


def test_submit_returns_sbatchs_id() -> None:
    executor, runner = slurm(result("67890"))
    assert executor.submit(JobResources(job_name="test"), ["python", "w.py"]) == "67890"
    assert runner.commands[0][0] == "sbatch"


# --- job_state: the scheduler's word -------------------------------------------


@pytest.mark.parametrize(
    ("answer", "state"),
    [(result("RUNNING"), "RUNNING"), (result(""), None), (refused(), None)],
)
def test_job_state(answer: object, state: str | None) -> None:
    executor, _ = slurm(answer)
    assert executor.job_state("12345") == state


# --- job_status: the live queue ------------------------------------------------


class TestJobStatus:
    def test_any_live_element(self) -> None:
        executor, runner = slurm(result("12_0|RUNNING\n12_[1-4]|PENDING"))
        assert executor.job_status("12;cluster").status is R
        assert runner.commands[0][:3] == ["squeue", "-j", "12"]

    @pytest.mark.parametrize(
        "answer",
        [
            result(""),
            result(stderr="slurm_load_jobs error: Invalid job id specified", code=1),
        ],
    )
    def test_not_listed_has_ended(self, answer: object) -> None:
        assert slurm(answer)[0].job_status("12").status is E

    @pytest.mark.parametrize(
        "answer",
        [
            result(stderr="Unable to contact slurm controller", code=1),
            OSError("no squeue"),
        ],
    )
    def test_controller_down_is_unknown(self, answer: object) -> None:
        assert slurm(answer)[0].job_status("12").status is U


# --- job_states: how each element stands or ended ------------------------------


class TestParsing:
    @pytest.mark.parametrize(
        ("raw", "status", "reason"),
        [
            ("PENDING", Q, "PENDING"),
            ("REQUEUED", Q, "REQUEUED"),
            ("RUNNING", R, "RUNNING"),
            ("COMPLETING", R, "COMPLETING"),
            ("COMPLETED", E, "COMPLETED"),
            ("OUT_OF_MEMORY", E, "OUT_OF_MEMORY"),
            ("CANCELLED by 12345", E, "CANCELLED"),
            ("CANCELLED+", E, "CANCELLED"),
            ("TIMEOUT", E, "TIMEOUT"),
            ("NODE_FAIL", E, "NODE_FAIL"),
            ("SOMETHING_NEW", U, "SOMETHING_NEW"),
        ],
    )
    def test_states(self, raw: str, status: JobStatus, reason: str) -> None:
        assert _normalise_state(raw) == ElementState(status, reason)

    @pytest.mark.parametrize(
        ("spec", "indices"),
        [
            ("5", [5]),
            ("[4-6]", [4, 5, 6]),
            ("[0-3%2]", [0, 1, 2, 3]),
            ("[1,3,7-8]", [1, 3, 7, 8]),
        ],
    )
    def test_index_ranges(self, spec: str, indices: list[int]) -> None:
        assert _expand_indices(spec) == indices

    def test_array_with_pending_range_and_steps(self) -> None:
        text = "\n".join(
            [
                "123_0|COMPLETED",
                "123_0.batch|COMPLETED",
                "123_1|OUT_OF_MEMORY",
                "123_2|RUNNING",
                "123_[3-5%2]|PENDING",
                "999_0|FAILED",
            ]
        )
        elements = _parse_job_lines(text, "123")
        assert elements[0] == ElementState(E, "COMPLETED")
        assert elements[1] == ElementState(E, "OUT_OF_MEMORY")
        assert elements[2].status is R
        assert {i for i, s in elements.items() if s.status is Q} == {3, 4, 5}
        assert set(elements) == {0, 1, 2, 3, 4, 5}

    def test_plain_job(self) -> None:
        assert _parse_job_lines("77|TIMEOUT", "77") == {
            None: ElementState(E, "TIMEOUT")
        }


class TestJobStates:
    def test_sacct_answers_first(self) -> None:
        executor, runner = slurm(result("123_0|COMPLETED\n123_1|RUNNING"), result(""))
        states = executor.job_states("123")
        sacct = runner.commands[0]
        assert sacct[0] == "sacct" and "--allocations" in sacct
        assert states.get(0).reason == "COMPLETED"
        assert states.get(1).active
        assert states.get(7).status is U  # sacct didn't list it

    def test_cluster_suffix_is_stripped(self) -> None:
        executor, runner = slurm(result("123|RUNNING"), result(""))
        assert executor.job_states("123;levante").get(None).active
        assert "123" in runner.commands[0]

    def test_squeue_when_sacct_fails(self) -> None:
        executor, runner = slurm(
            refused("accounting disabled"), result("123_4|RUNNING")
        )
        states = executor.job_states("123")
        assert runner.commands[-1][0] == "squeue"
        assert states.get(4).active
        assert states.get(5) == ElementState(E)  # no longer queued

    def test_listed_nowhere_has_ended(self) -> None:
        assert slurm(result(""), result(""))[0].job_states("123").get(0).status is E

    def test_invalid_job_id_has_ended(self) -> None:
        invalid = result(
            stderr="slurm_load_jobs error: Invalid job id specified", code=1
        )
        assert slurm(result(""), invalid)[0].job_states("123").get(3).status is E

    def test_other_squeue_errors_are_unknown(self) -> None:
        down = result(stderr="Unable to contact controller", code=1)
        assert slurm(result(""), down)[0].job_states("123").get(3).status is U

    def test_missing_commands_are_unknown(self) -> None:
        assert slurm(OSError("no sacct"))[0].job_states("123").get(0).status is U

    def test_dry_run_asks_nothing(self) -> None:
        assert SlurmExecutor(mode="dry-run").job_states("DRYRUN") == JobStates()


class TestAccountingLag:
    """``sacct`` lags behind the controller; ``squeue`` wins where it lists."""

    def test_ended_in_sacct_is_final(self) -> None:
        executor, runner = slurm(result("123|COMPLETED"))
        assert executor.job_states("123").get(None).reason == "COMPLETED"
        assert len(runner.calls) == 1  # no need to ask the controller

    def test_a_running_job_never_reads_as_pending(self) -> None:
        executor, _ = slurm(result("123|PENDING"), result("123|RUNNING"))
        assert executor.job_states("123").get(None).status is R

    def test_a_finished_job_has_its_reason_before_sacct_does(self) -> None:
        executor, _ = slurm(result("123|RUNNING"), result("123|FAILED"))
        assert executor.job_states("123").get(None) == ElementState(E, "FAILED")

    def test_a_job_sacct_doesnt_know_yet(self) -> None:
        executor, runner = slurm(result(""), result("123|COMPLETED"))
        assert executor.job_states("123").get(None).reason == "COMPLETED"
        assert "--states=all" in runner.commands[-1]

    def test_array_elements_merge(self) -> None:
        executor, _ = slurm(
            result("123_0|COMPLETED\n123_[1-2]|PENDING"),
            result("123_1|RUNNING\n123_2|PENDING"),
        )
        states = executor.job_states("123")
        assert states.get(0).reason == "COMPLETED"  # only sacct still has it
        assert states.get(1).status is R
        assert states.get(2).status is Q

    def test_controller_unreachable_keeps_sacct(self) -> None:
        executor, _ = slurm(result("123|RUNNING"), result(stderr="Unable", code=1))
        assert executor.job_states("123").get(None).status is R
