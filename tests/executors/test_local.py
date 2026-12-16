"""The local executor: runs the command right away, here."""

from __future__ import annotations

from reflow.executors import ElementState, JobResources, JobStatus
from reflow.executors.local import LocalExecutor

from ..helpers import Scripted


def test_submit_runs_and_remembers_how_it_ended() -> None:
    executor = LocalExecutor(capture_output=True)
    done = executor.submit(JobResources(job_name="test"), ["true"])
    failed = executor.submit(JobResources(job_name="test"), ["false"])
    assert done.startswith("local-")
    assert (executor.job_state(done), executor.job_state(failed)) == (
        "COMPLETED",
        "FAILED",
    )


def test_unknown_jobs_and_cancelling() -> None:
    executor = LocalExecutor()
    assert executor.job_state("unknown-id") is None
    executor.cancel("some-id")  # nothing to cancel


def test_local_jobs_have_always_ended() -> None:
    executor = LocalExecutor()
    assert executor.job_status("local-1").status is JobStatus.ENDED
    assert executor.job_states("local-unknown").get(None).status is JobStatus.ENDED


def test_a_command_that_cant_start_is_remembered_as_unknown() -> None:
    executor = LocalExecutor(runner=Scripted(FileNotFoundError("no such program")))
    job_id = executor.submit(JobResources(job_name="test"), ["nope"])
    assert executor.job_state(job_id) is None
    assert executor.job_states(job_id).get(None) == ElementState(JobStatus.ENDED, "")


def test_job_states_say_how_a_job_here_ended() -> None:
    executor = LocalExecutor(capture_output=True)
    done = executor.submit(JobResources(job_name="t"), ["true"])
    failed = executor.submit(JobResources(job_name="t"), ["false"])
    assert executor.job_states(done).get(None).reason == "COMPLETED"
    assert executor.job_states(failed).get(None).reason == "FAILED"
