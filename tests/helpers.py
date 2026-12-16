"""Helpers the tests share: scheduler output, a scripted runner, stores."""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

from reflow.executors import ElementState, Executor, JobResources, JobStates, JobStatus
from reflow.executors.util import CommandResult, ExecutorError
from reflow.stores.sqlite import SqliteStore


def result(stdout: str = "", stderr: str = "", code: int = 0) -> CommandResult:
    """What a scheduler command printed, and how it exited."""
    return CommandResult(cmd=[], stdout=stdout, stderr=stderr, returncode=code)


def refused(stderr: str = "error", code: int = 1) -> ExecutorError:
    """The error a runner raises for a command that failed."""
    return ExecutorError(result(stderr=stderr, code=code))


Answer = CommandResult | BaseException


class Scripted:
    """A runner that answers each command with the next scripted answer.

    An answer is a `CommandResult`, or an exception to raise. A failed
    result raises `ExecutorError` when the caller checks (``check=True``),
    as ``run_cmd`` does. With one answer, every command gets it.
    """

    def __init__(self, *answers: Answer) -> None:
        self.answers = list(answers) or [result()]
        self.calls: list[tuple[list[str], bool]] = []

    def __call__(self, cmd: list[str], *, check: bool = True) -> CommandResult:
        self.calls.append((cmd, check))
        answer = self.answers[0] if len(self.answers) == 1 else self.answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        answer = CommandResult(cmd, answer.stdout, answer.stderr, answer.returncode)
        if check and answer.returncode:
            raise ExecutorError(answer)
        return answer

    @property
    def commands(self) -> list[list[str]]:
        """The commands run, in order."""
        return [cmd for cmd, _ in self.calls]


def new_store(path: Path) -> SqliteStore:
    """An initialised SQLite store in *path*."""
    store = SqliteStore(str(path / "db.sqlite"))
    store.init()
    return store


def task_states(store: SqliteStore, run_id: str, task: str) -> dict[int | None, str]:
    """The state of each instance of *task*, by array index."""
    return {
        (None if row["array_index"] is None else int(row["array_index"])): row["state"]
        for row in store.list_task_instances(run_id, task_name=task)
    }


def flags(command: Iterable[str], flag: str) -> list[str]:
    """The values given after each *flag* in *command*."""
    parts = list(command)
    return [parts[i + 1] for i, part in enumerate(parts[:-1]) if part == flag]


class FakeExecutor(Executor):
    """Records submissions; plays a scheduler that knows nothing by default."""

    def __init__(self) -> None:
        super().__init__()
        self.submitted: list[tuple[str, JobResources, list[str]]] = []
        self.states: dict[str, JobStates] = {}
        self.status: dict[str, ElementState] = {}

    def submit(self, resources: JobResources, command: list[str]) -> str:
        job_id = f"J{len(self.submitted) + 1}"
        self.submitted.append((job_id, resources, command))
        return job_id

    def cancel(self, job_id: str) -> None:
        pass

    def job_state(self, job_id: str) -> str | None:
        return None

    def job_states(self, job_id: str) -> JobStates:
        return self.states.get(job_id, JobStates())

    def job_status(self, job_id: str) -> ElementState:
        return self.status.get(job_id, ElementState(JobStatus.UNKNOWN))

    def task_jobs(self) -> list[str]:
        return [
            j for j, res, _ in self.submitted if not res.job_name.endswith("dispatch")
        ]

    def last_after_ref(self) -> str | None:
        """``--after-ref`` of the most recent dispatch job."""
        for _, res, cmd in reversed(self.submitted):
            if res.job_name.endswith("dispatch"):
                return (
                    cmd[cmd.index("--after-ref") + 1] if "--after-ref" in cmd else None
                )
        return None


def ended(reason: str) -> ElementState:
    """An ended job, and why."""
    return ElementState(JobStatus.ENDED, reason)
