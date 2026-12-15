"""``cancel`` raises when the scheduler refuses; ``cancel_many`` goes on."""

from __future__ import annotations

from collections.abc import Callable
from unittest.mock import patch

import pytest

from reflow.executors import Executor
from reflow.executors.flux import FluxExecutor
from reflow.executors.lsf import LSFExecutor
from reflow.executors.pbs import PBSExecutor
from reflow.executors.sge import SGEExecutor
from reflow.executors.slurm import SlurmExecutor
from reflow.executors.util import CommandResult, ExecutorError

BACKENDS: dict[str, Callable[[], Executor]] = {
    "slurm": lambda: SlurmExecutor(mode="sbatch"),
    "pbs": lambda: PBSExecutor(mode="qsub"),
    "lsf": lambda: LSFExecutor(mode="bsub"),
    "sge": lambda: SGEExecutor(mode="qsub"),
    "flux": lambda: FluxExecutor(mode="flux"),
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


def _failed(stderr: str) -> ExecutorError:
    return ExecutorError(CommandResult(cmd=[], stdout="", stderr=stderr, returncode=1))


def _module(executor: Executor) -> str:
    return f"{type(executor).__module__}.run_cmd"


@pytest.mark.parametrize(("name", "message"), GONE)
def test_cancelling_a_gone_job_is_fine(name: str, message: str) -> None:
    executor = BACKENDS[name]()
    with patch(_module(executor), side_effect=_failed(message)):
        executor.cancel("7")


@pytest.mark.parametrize("name", BACKENDS)
def test_refusal_raises(name: str) -> None:
    executor = BACKENDS[name]()
    with (
        patch(_module(executor), side_effect=_failed(REFUSED[name])),
        pytest.raises(ExecutorError, match="(?i)denied|unauthorized|privileges|own"),
    ):
        executor.cancel("7")


@pytest.mark.parametrize("name", ["slurm", "pbs", "lsf", "sge"])
def test_cancel_many_logs_refusals_and_goes_on(
    name: str, caplog: pytest.LogCaptureFixture
) -> None:
    executor = BACKENDS[name]()
    ok = CommandResult(cmd=[], stdout="", stderr="", returncode=0)
    with patch(_module(executor), side_effect=[_failed(REFUSED[name]), ok]) as run:
        executor.cancel_many(["7", "8"])
    assert run.call_count == 2
    assert "cancelling job 7 failed" in caplog.text
