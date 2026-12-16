"""Abstract executor interface for reflow."""

from __future__ import annotations

import abc
import copy
import enum
import logging
import sys
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TypeVar, cast

from ..config import Config
from .util import CommandResult, ExecutorError, Runner, run_cmd

logger = logging.getLogger(__name__)

_E = TypeVar("_E", bound="Executor")


@dataclass(init=False)
class JobResources:
    """Resource request for one task submission."""

    job_name: str
    cpus: int
    time_limit: str
    mem: str
    array: str | None
    output_path: Path | None
    error_path: Path | None
    submit_options: dict[str, Any]
    backend: str | None
    workdir: Path | None
    """Where the job starts; ``None``: the scheduler's default."""

    def __init__(
        self,
        job_name: str = "",
        cpus: int = 1,
        time_limit: str = "00:30:00",
        mem: str = "4G",
        array: str | None = None,
        output_path: Path | None = None,
        error_path: Path | None = None,
        submit_options: dict[str, Any] | None = None,
        backend: str | None = None,
        extra: dict[str, Any] | None = None,
        workdir: Path | None = None,
    ) -> None:
        merged: dict[str, Any] = dict(submit_options or {})
        if extra:
            merged.update(extra)

        self.job_name = job_name
        self.cpus = cpus
        self.time_limit = time_limit
        self.mem = mem
        self.array = array
        self.output_path = output_path
        self.error_path = error_path
        self.submit_options = merged
        self.backend = backend
        self.workdir = workdir

    def in_workdir(self, path: Path | None) -> Path | None:
        """Return *path*, relative paths taken from `workdir`.

        For schedulers that would read a relative path from somewhere
        else (the submit command's own directory).
        """
        if path is None or path.is_absolute() or self.workdir is None:
            return path
        return self.workdir / path

    @property
    def extra(self) -> dict[str, Any]:
        """Backward-compatible alias for scheduler-native submit options."""
        return self.submit_options

    @property
    def partition(self) -> str | None:
        return self.submit_options.get("partition")

    @property
    def account(self) -> str | None:
        return self.submit_options.get("account")

    @property
    def mail_user(self) -> str | None:
        return self.submit_options.get("mail_user")

    @property
    def mail_type(self) -> str | None:
        return self.submit_options.get("mail_type")

    @property
    def signal(self) -> str | None:
        return self.submit_options.get("signal")


class JobStatus(str, enum.Enum):
    """Scheduler-independent state of a job or array element."""

    QUEUED = "QUEUED"
    """Waiting to start (pending, held, requeued, suspended)."""
    RUNNING = "RUNNING"
    """Executing, or finishing up."""
    ENDED = "ENDED"
    """Finished, whatever the outcome; see ``ElementState.reason``."""
    UNKNOWN = "UNKNOWN"
    """The scheduler could not tell, or the backend cannot query this."""


@dataclass(frozen=True)
class ElementState:
    """State of one job or array element.

    Attributes
    ----------
    status : JobStatus
        Normalised state.
    reason : str
        The scheduler's own word for it, e.g. ``"OUT_OF_MEMORY"`` or
        ``"TIMEOUT"``; empty if the scheduler gave none.

    """

    status: JobStatus
    reason: str = ""

    @property
    def active(self) -> bool:
        """Whether the job may still run or is running."""
        return self.status in (JobStatus.QUEUED, JobStatus.RUNNING)


UNKNOWN_STATE = ElementState(JobStatus.UNKNOWN)


@dataclass(frozen=True)
class JobStates:
    """States of all elements of one submitted job.

    Attributes
    ----------
    elements : Mapping[int | None, ElementState]
        Per array index; key ``None`` for a job that is not an array.
    default : ElementState
        State of elements the scheduler did not list.  ``UNKNOWN`` unless
        the backend knows that unlisted elements have ended (e.g. a
        queue listing, which only shows live jobs).

    """

    elements: Mapping[int | None, ElementState] = field(default_factory=dict)
    default: ElementState = UNKNOWN_STATE

    def get(self, index: int | None) -> ElementState:
        """State of array element *index* (``None`` for a non-array job)."""
        if index in self.elements:
            return self.elements[index]
        if index is not None and None in self.elements:
            # A non-array listing covers every index of the job.
            return self.elements[None]
        return self.default

    def overall(self) -> ElementState:
        """Combine all elements into one state: is any still alive.

        ``RUNNING`` if any element runs, else ``QUEUED`` if any is
        queued.  Otherwise ``UNKNOWN`` if any listed element is unknown,
        ``ENDED`` if every listed element ended, and `default` if the
        scheduler listed nothing.  Listings are taken to be complete
        (``sacct``, a queue listing, or one entry per Flux job).
        """
        return summarise(self.elements.values(), self.default)


def summarise(
    states: Iterable[ElementState], default: ElementState = UNKNOWN_STATE
) -> ElementState:
    """Combine the states of several elements, as in `JobStates.overall`."""
    listed = list(states)
    for status in (JobStatus.RUNNING, JobStatus.QUEUED, JobStatus.UNKNOWN):
        for state in listed:
            if state.status is status:
                return state
    return listed[0] if listed else default


class Executor(abc.ABC):
    """Base class for workload-manager executors.

    Subclasses must implement [`submit`][submit], [`cancel`][cancel], and
    [`job_state`][job_state].  The `array_index_env_var`
    class attribute tells the worker which environment variable carries the
    array task index at runtime.

    Key normalisation
    -----------------
    Users write scheduler-agnostic config (e.g. ``partition = "gpu"``
    or ``queue = "batch"``).  Each executor declares a
    :attr:`_KEY_ALIASES` mapping that rewrites incoming keys to the
    backend's native vocabulary before rendering CLI flags.  This
    means ``partition`` and ``queue`` are treated as synonyms — a
    user never needs to know which scheduler is active.

    Running the scheduler's commands
    --------------------------------
    Every scheduler command goes through `runner` (default
    ``run_cmd``), behind `prefix`.  A
    service that submits on behalf of users runs them as the user::

        executor = SlurmExecutor(sbatch="/usr/bin/sbatch", ...)
        as_jane = executor.with_prefix(["sudo", "-n", "-u", "jane", "--"])
        job_id = as_jane.submit(resources, command)

    `build_submit` returns the command `submit` would run, without
    running it.  The methods are synchronous; call them in a thread
    (``asyncio.to_thread``) from async code.
    """

    #: Environment variable that the scheduler sets to the array task
    #: index inside a running job.  Overridden by each backend.
    array_index_env_var: str = "SLURM_ARRAY_TASK_ID"

    #: Keys in *submit_options* that are internal to reflow and should
    #: not be rendered as scheduler flags.
    _internal_keys: frozenset[str] = frozenset({"python", "mode"})

    #: Map from alias keys to this backend's native key.
    #: For example, Slurm maps ``{"queue": "partition"}`` so that a
    #: PBS user's ``queue = "batch"`` becomes ``--partition batch``.
    #: Subclasses override this.
    _KEY_ALIASES: dict[str, str] = {}

    def __init__(
        self,
        mode: str = "",
        python: str = "",
        config: Config | None = None,
        *,
        runner: Runner | None = None,
        prefix: Sequence[str] = (),
    ) -> None:
        self.python = python or sys.executable
        self._config = config or Config()
        #: Runs each scheduler command; ``None``: ``run_cmd``.
        self.runner: Runner | None = runner
        #: Put in front of every scheduler command, e.g.
        #: ``("sudo", "-n", "-u", "jane", "--")``.
        self.prefix: tuple[str, ...] = tuple(prefix)

    def with_prefix(self: _E, prefix: Sequence[str]) -> _E:
        """Return a copy that puts *prefix* in front of every command.

        Cheap: nothing is detected or queried again.  The copy shares
        the runner and configuration.

        Parameters
        ----------
        prefix : Sequence[str]
            For example ``["sudo", "-n", "-u", "jane", "--"]``; ``[]``
            for none.

        """
        clone = copy.copy(self)
        clone.prefix = tuple(prefix)
        return clone

    def _run(self, cmd: list[str], *, check: bool = True) -> CommandResult:
        """Run a scheduler command behind `prefix`, with `runner`.

        Without a runner this calls the ``run_cmd`` of the executor's own
        module, looked up at call time, so that patching
        ``reflow.executors.<backend>.run_cmd`` (as tests do) still works.
        """
        runner = self.runner
        if runner is None:
            module = sys.modules.get(type(self).__module__)
            runner = cast(Runner, getattr(module, "run_cmd", run_cmd))
        if check:  # the default: call exactly as before the runner existed
            return runner([*self.prefix, *cmd])
        return runner([*self.prefix, *cmd], check=False)

    def build_submit(self, resources: JobResources, command: list[str]) -> list[str]:
        """Return the command `submit` runs for *command*, without running it.

        The command is returned without `prefix`.  Useful to log or audit
        a submission, or to show it in a dry run.

        Parameters
        ----------
        resources : JobResources
            The resources asked for.
        command : list[str]
            What the job runs.

        Returns
        -------
        list[str]
            The scheduler's submit command and its arguments.

        """
        raise NotImplementedError(
            f"{type(self).__name__} does not submit through a command"
        )

    @abc.abstractmethod
    def submit(self, resources: JobResources, command: list[str]) -> str:
        """Submit a job and return its identifier."""

    #: Lower-case fragments of the messages with which the backend's cancel
    #: command says the job is already gone (finished, or unknown to the
    #: scheduler). Cancelling such a job again is not an error.
    cancel_gone_messages: tuple[str, ...] = ()

    @abc.abstractmethod
    def cancel(self, job_id: str) -> None:
        """Cancel a submitted or running job.

        Raises
        ------
        ExecutorError
            The scheduler refused, e.g. because the job belongs to another
            user.  A job that has already ended, or that the scheduler no
            longer knows, is not an error: cancelling is idempotent.

        """

    def _cancel(self, cmd: list[str]) -> None:
        """Run the cancel command *cmd*; raise unless the job is gone."""
        try:
            self._run(cmd)
        except ExecutorError as exc:
            text = f"{exc.result.stdout}\n{exc.result.stderr}".lower()
            if any(message in text for message in self.cancel_gone_messages):
                logger.debug("%s: job already gone: %s", cmd[0], text.strip())
                return
            raise

    @abc.abstractmethod
    def job_state(self, job_id: str) -> str | None:
        """Query the current state of a job."""

    def element_job_ids(self, job_id: str, indices: list[int]) -> dict[int, str] | None:
        """Split an array submission into one job id per element.

        Backends whose arrays are a single scheduler job (Slurm, PBS, LSF,
        SGE) return ``None``: every element shares *job_id*.  Backends
        that create one job per element (Flux ``--cc``) return
        ``{index: element_job_id}`` so each instance can store its own.
        """
        return None

    def cancel_many(self, job_ids: list[str]) -> None:
        """Cancel several jobs, best effort; backends may batch this.

        Unlike `cancel` this doesn't raise when the scheduler refuses: it
        logs a warning and goes on with the other jobs.
        """
        for job_id in job_ids:
            try:
                self.cancel(job_id)
            except ExecutorError as exc:
                logger.warning("cancelling job %s failed: %s", job_id, exc)

    def job_states(self, job_id: str) -> JobStates:
        """Return the normalised state of every element of *job_id*.

        Used to find task instances whose job ended without a result and
        to decide whether a run is still alive.  The default knows
        nothing (every element ``UNKNOWN``), which callers must treat as
        "may still be running".  Backends override this.
        """
        return JobStates()

    def job_status(self, job_id: str) -> ElementState:
        """Tell whether *job_id* is still in the scheduler or has ended.

        Unlike `job_states` this needs no accounting database: backends
        ask the live queue (``squeue``, ``qstat``, ``bjobs``,
        ``flux jobs``).  The answer is

        - ``QUEUED`` / ``RUNNING`` if any element may still run;
        - ``ENDED`` if the queue was asked and does not hold the job
          (any more), whether it ran or not;
        - ``UNKNOWN`` if the query itself failed.

        Callers treat ``UNKNOWN`` as "may still be running".  The
        default combines `job_states`; backends override it.
        """
        if job_id == "DRYRUN":
            return ElementState(JobStatus.ENDED, "dry-run")
        return self.job_states(job_id).overall()

    def jobs_status(self, job_ids: list[str]) -> ElementState:
        """Return the combined `job_status` of several jobs: alive if any is.

        Stops at the first job that is queued or running.  Backends that
        can ask about many jobs in one call (Flux) override this.
        """
        states: list[ElementState] = []
        for job_id in job_ids:
            state = self.job_status(job_id)
            if state.active:
                return state
            states.append(state)
        return summarise(states)

    def dependency_options(self, job_ids: list[str]) -> dict[str, Any]:
        """Return *submit_options* entries for depending on *job_ids*.

        The dispatch loop calls this to build the dependency specification
        for the follow-up dispatch job.  Each backend returns the correct
        key/value pair for its scheduler.

        The default implementation produces Slurm-style
        ``{"dependency": "afterany:ID1:ID2"}``.

        Parameters
        ----------
        job_ids : list[str]
            Job identifiers to depend on.

        Returns
        -------
        dict[str, str]
            Entries to merge into *submit_options*.

        """
        return {"dependency": "afterany:" + ":".join(job_ids)}

    def _normalize_options(self, options: dict[str, Any]) -> dict[str, Any]:
        """Rewrite alias keys to this backend's native vocabulary.

        Applies :attr:`_KEY_ALIASES`, skips :attr:`_internal_keys`,
        and returns a new dict.  The original is not mutated.

        For example, on a PBS executor with
        ``_KEY_ALIASES = {"partition": "queue"}``, an incoming
        ``{"partition": "gpu"}`` becomes ``{"queue": "gpu"}``.
        If both the alias and the native key are present, the
        native key wins (it is more specific).
        """
        if not self._KEY_ALIASES:
            return {k: v for k, v in options.items() if k not in self._internal_keys}
        out: dict[str, Any] = {}
        for key, value in options.items():
            if key in self._internal_keys:
                continue
            native = self._KEY_ALIASES.get(key, key)
            # Don't overwrite a native key that's already present.
            if native in out and key != native:
                continue
            out[native] = value
        return out

    def _render_dash_option(self, key: str, value: Any) -> list[str]:
        """Render a submit option as ``-key value``, for single-dash commands.

        For bsub and Grid Engine's qsub, whose options all take one dash
        whatever their length: ``{"R": "span[hosts=1]"}`` -> ``-R ...``,
        ``{"app": "x"}`` -> ``-app x``, ``True`` alone: the flag.
        """
        if value is None or value is False:
            return []
        flag = f"-{key}"
        if value is True:
            return [flag]
        if isinstance(value, (list, tuple)):
            return [part for item in value for part in (flag, str(item))]
        return [flag, str(value)]

    def _render_submit_option(self, key: str, value: Any) -> list[str]:
        """Render a single submit option as CLI flags.

        Handles booleans, lists, ``None``, and scalar values.
        Keys are converted from ``snake_case`` to ``--kebab-case``.
        """
        if value is None or value is False:
            return []
        flag = (
            f"--{key.replace('_', '-')}" if not str(key).startswith("-") else str(key)
        )
        if value is True:
            return [flag]
        if isinstance(value, (list, tuple)):
            rendered: list[str] = []
            for item in value:
                rendered.extend([flag, str(item)])
            return rendered
        return [flag, str(value)]
