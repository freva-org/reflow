"""Flux: one job per array element, repeated dependencies. Recorded output only.

``flux submit --cc=IDSET`` creates a separate job per index and prints
one id per line; reflow keeps all of them.
"""

from __future__ import annotations

import logging

import pytest

from reflow.executors import JobResources, JobStatus
from reflow.executors.flux import FluxExecutor

from ..helpers import Scripted, flags, refused, result

Q, R, E, U = JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.ENDED, JobStatus.UNKNOWN


def flux(*answers: object) -> tuple[FluxExecutor, Scripted]:
    runner = Scripted(*answers)  # type: ignore[arg-type]
    return FluxExecutor(mode="flux", flux="flux", runner=runner), runner


def array(spec: str = "0-2") -> JobResources:
    return JobResources(job_name="wf-convert", array=spec)


# --- the submit command --------------------------------------------------------


class TestFluxSubmit:
    def test_resources(self) -> None:
        resources = JobResources(
            job_name="myjob", cpus=4, time_limit="01:00:00", mem="8G"
        )
        cmd = flux()[0].build_submit(resources, ["python", "worker.py"])
        assert cmd[:2] == ["flux", "submit"]
        assert flags(cmd, "--job-name") == ["myjob"] and flags(cmd, "--cores") == ["4"]
        assert flags(cmd, "-t") == ["3600s"]  # Flux standard duration
        assert [c for c in cmd if "alloc.mem" in c] == ["--setattr=system.alloc.mem=8G"]
        assert cmd[-2:] == ["python", "worker.py"]

    def test_array_job_name_carries_the_index(self) -> None:
        cmd = flux()[0].build_submit(array(), ["echo"])
        assert "--cc=0-2" in cmd
        assert flags(cmd, "--job-name") == ["wf-convert.{cc}"]

    def test_plain_job_name_unchanged(self) -> None:
        cmd = flux()[0].build_submit(JobResources(job_name="wf-one"), ["echo"])
        assert flags(cmd, "--job-name") == ["wf-one"]
        assert not any(c.startswith("--cc") for c in cmd)

    def test_parallelism_limit_is_dropped_with_a_warning(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING):
            cmd = flux()[0].build_submit(array("0-99%10"), ["echo"])
        assert "--cc=0-99" in cmd
        assert "array_parallelism=10" in caplog.text

    def test_one_dependency_flag_per_job(self) -> None:
        executor = flux()[0]
        res = JobResources(
            job_name="x", submit_options=executor.dependency_options(["ƒa,ƒb", "ƒc"])
        )
        assert [
            c for c in executor.build_submit(res, ["echo"]) if "dependency" in c
        ] == [
            "--dependency=afterany:ƒa",
            "--dependency=afterany:ƒb",
            "--dependency=afterany:ƒc",
        ]


class TestSubmit:
    @pytest.mark.parametrize("printed", ["f123abc456", "note: something\nf123abc456"])
    def test_a_single_job_returns_its_id(self, printed: str) -> None:
        executor, _ = flux(result(printed))
        assert executor.submit(JobResources(job_name="x"), ["echo"]) == "f123abc456"

    def test_an_array_returns_all_ids_in_index_order(self) -> None:
        printed = result("ƒA\nƒB\nƒC")
        # Flux printed them out of index order; the names say which is which.
        names = result("ƒA wf-convert.2\nƒB wf-convert.0\nƒC wf-convert.1")
        executor, runner = flux(printed, names)
        assert executor.submit(array(), ["echo"]) == "ƒB,ƒC,ƒA"
        listing = runner.commands[1]
        assert listing[:2] == ["flux", "jobs"] and listing[-3:] == ["ƒA", "ƒB", "ƒC"]

    def test_an_array_falls_back_to_print_order(self) -> None:
        executor, _ = flux(result("f1\nf2"), refused())
        assert executor.submit(array("0-1"), ["echo"]) == "f1,f2"

    def test_decimal_and_ascii_ids_are_accepted(self) -> None:
        names = result("123 wf-convert.0\nf3x wf-convert.1")
        executor, _ = flux(result("123\nf3x"), names)
        assert executor.submit(array("0-1"), ["echo"]) == "123,f3x"

    def test_unexpected_output_gives_its_last_line(self) -> None:
        executor, _ = flux(result("no ids\nhere either"))
        assert executor.submit(JobResources(job_name="x"), ["echo"]) == "here either"


class TestElementJobIds:
    def test_ids_map_to_sorted_indices(self) -> None:
        assert flux()[0].element_job_ids("ƒa,ƒb,ƒc", [7, 3, 5]) == {
            3: "ƒa",
            5: "ƒb",
            7: "ƒc",
        }

    def test_single_element(self) -> None:
        assert flux()[0].element_job_ids("ƒa", [4]) == {4: "ƒa"}

    def test_a_count_mismatch_keeps_the_group(self) -> None:
        assert flux()[0].element_job_ids("ƒa,ƒb", [0, 1, 2]) is None


class TestCancel:
    def test_groups_are_cancelled_in_one_call(self) -> None:
        executor, runner = flux()
        executor.cancel_many(["ƒa,ƒb", "ƒc", "DRYRUN"])
        assert runner.commands == [["flux", "cancel", "ƒa", "ƒb", "ƒc"]]

    def test_large_sets_go_in_batches(self) -> None:
        executor, runner = flux()
        executor.cancel(",".join(f"f{i}" for i in range(450)))
        assert [len(c) - 2 for c in runner.commands] == [200, 200, 50]

    def test_cancel_many_logs_and_goes_on(self) -> None:
        executor, runner = flux(refused(), result())
        executor.cancel_many([f"f{i}" for i in range(250)])
        assert len(runner.calls) == 2


# --- job_state: the scheduler's word -------------------------------------------


@pytest.mark.parametrize(
    ("answer", "state"),
    [
        (result("R"), "RUNNING"),
        (result("CD"), "COMPLETED"),
        (result("F"), "FAILED"),
        (result("XY"), "XY"),
        (result(""), None),
        (refused(), None),
        (FileNotFoundError(), None),
    ],
)
def test_job_state(answer: object, state: str | None) -> None:
    assert flux(answer)[0].job_state("f123") == state


# --- job_status: the live queue ------------------------------------------------


class TestJobStatus:
    def test_a_group_is_alive_while_one_runs(self) -> None:
        assert (
            flux(result("ƒa INACTIVE COMPLETED\nƒb RUN"))[0].job_status("ƒa,ƒb").status
            is R
        )

    def test_all_inactive_has_ended(self) -> None:
        assert flux(result("ƒa INACTIVE COMPLETED"))[0].job_status("ƒa").status is E

    def test_ascii_and_unicode_ids_match(self) -> None:
        assert flux(result("ƒa SCHED"))[0].job_status("fa").status is Q

    def test_a_purged_job_has_ended(self) -> None:
        purged = result("ƒb RUN", stderr="flux-jobs: ERROR: JobID ƒa unknown", code=1)
        assert flux(purged)[0].job_status("ƒa").status is E
        assert flux(purged)[0].job_status("ƒa,ƒb").status is R

    @pytest.mark.parametrize(
        "answer",
        [
            result(stderr="flux-jobs: ERROR: JobID ƒz unknown", code=1),  # another job
            result(stderr="flux-jobs: ERROR: Unable to connect to Flux", code=1),
            OSError("no flux"),
        ],
    )
    def test_no_answer_about_this_job_is_unknown(self, answer: object) -> None:
        assert flux(answer)[0].job_status("ƒa").status is U

    def test_several_jobs_at_once(self) -> None:
        executor, runner = flux(result("ƒa INACTIVE COMPLETED\nƒb INACTIVE FAILED"))
        assert executor.jobs_status(["ƒa", "ƒb"]).status is E
        assert len(runner.calls) == 1


# --- job_states: per element -----------------------------------------------------


class TestJobStates:
    def test_a_group_is_keyed_by_index(self) -> None:
        listing = result(
            "ƒa INACTIVE COMPLETED wf-convert.0\n"
            "ƒb RUN wf-convert.1\n"
            "ƒc INACTIVE TIMEOUT wf-convert.2\n"
            "ƒd SCHED wf-convert.3"
        )
        states = flux(listing)[0].job_states("ƒa,ƒb,ƒc,ƒd")
        assert states.get(0).status is E and states.get(1).status is R
        assert (states.get(2).status, states.get(2).reason) == (E, "TIMEOUT")
        assert states.get(3).status is Q

    def test_a_single_job_covers_any_index(self) -> None:
        states = flux(result("ƒa INACTIVE FAILED wf-convert.4"))[0].job_states("ƒa")
        assert states.get(4).reason == "FAILED"

    @pytest.mark.parametrize(
        "answer", [OSError("no flux"), result(stderr="boom", code=1)]
    )
    def test_a_failed_query_is_unknown(self, answer: object) -> None:
        assert flux(answer)[0].job_states("ƒa").get(0).status is U

    def test_dry_run_asks_nothing(self) -> None:
        executor, runner = flux()
        executor.job_states("DRYRUN")
        assert runner.calls == []
