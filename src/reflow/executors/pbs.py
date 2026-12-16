"""PBS executor for reflow (PBS Pro, OpenPBS, Torque).

Supports both PBS Pro (``-J`` array flag) and Torque (``-t`` array
flag).  The variant is auto-detected from ``qstat --version`` output
or can be set explicitly via ``array_flag``.
"""

from __future__ import annotations

import logging
import os
import re
import sys
from collections.abc import Sequence

from ..config import Config
from . import ElementState, Executor, JobResources, JobStates, JobStatus
from .units import hms, memory_in
from .util import ExecutorError, Runner

# Executor._run looks run_cmd up in this module, so tests can patch it.
from .util import run_cmd as run_cmd

logger = logging.getLogger(__name__)

# PBS Pro uses -J, Torque uses -t for array jobs.
_ARRAY_FLAG_PBS_PRO = "-J"
_ARRAY_FLAG_TORQUE = "-t"


def _detect_pbs_variant(qstat: str = "qstat", run: Runner | None = None) -> str:
    """Return ``"-J"`` for PBS Pro / OpenPBS or ``"-t"`` for Torque.

    *run* runs ``qstat --version``; ``None``: this module's ``run_cmd``.
    """
    try:
        result = (run or run_cmd)([qstat, "--version"])
        combined = (result.stdout + " " + result.stderr).lower()
        # PBS Pro and OpenPBS: "pbs_version = 23.06.06"; Torque: "Version: 6.1.3".
        if "pbs pro" in combined or "openpbs" in combined or "pbs_version" in combined:
            return _ARRAY_FLAG_PBS_PRO
        return _ARRAY_FLAG_TORQUE
    except (ExecutorError, FileNotFoundError, OSError):
        # Default to PBS Pro if we can't detect.
        return _ARRAY_FLAG_PBS_PRO


class PBSExecutor(Executor):
    """Submit, cancel, and query PBS / Torque jobs.

    Parameters
    ----------
    mode : str
        ``"qsub"`` for live submission, ``"dry-run"`` for logging only.
    qsub : str
        Path to the ``qsub`` binary.
    qdel : str
        Path to the ``qdel`` binary.
    qstat : str
        Path to the ``qstat`` binary.
    array_flag : str or None
        ``"-J"`` for PBS Pro / OpenPBS, ``"-t"`` for Torque.
        Auto-detected when ``None``.
    python : str
        Python interpreter for worker jobs.
    config : Config or None
        User configuration.

    """

    #: ``qdel: Job has finished`` (PBS Pro), ``Unknown Job Id`` (PBS, Torque).
    cancel_gone_messages = ("job has finished", "unknown job id")

    array_index_env_var: str = "PBS_ARRAY_INDEX"
    _internal_keys: frozenset[str] = frozenset(
        {"python", "qsub", "qdel", "qstat", "mode"}
    )
    # PBS calls it "queue"; accept "partition" from Slurm users.
    _KEY_ALIASES: dict[str, str] = {"partition": "queue"}

    def __init__(
        self,
        mode: str = "qsub",
        qsub: str = "qsub",
        qdel: str = "qdel",
        qstat: str = "qstat",
        array_flag: str | None = None,
        python: str = "",
        config: Config | None = None,
        *,
        runner: Runner | None = None,
        prefix: Sequence[str] = (),
    ) -> None:
        self.mode = mode
        self.qsub = qsub
        self.qdel = qdel
        self.qstat = qstat
        super().__init__(python=python, config=config, runner=runner, prefix=prefix)
        # After the base: detection goes through the runner and prefix.
        self.array_flag = array_flag or _detect_pbs_variant(qstat, self._run)

    @classmethod
    def from_environment(cls, config: Config | None = None) -> PBSExecutor:
        """Build from ``REFLOW_*`` environment variables and config."""
        cfg = config or Config()
        mode = os.getenv("REFLOW_MODE") or cfg.executor_mode or "qsub"
        python = os.getenv("REFLOW_PYTHON") or cfg.executor_python or sys.executable
        return cls(
            mode=mode.strip().lower(),
            qsub=os.getenv("REFLOW_QSUB", "qsub"),
            qdel=os.getenv("REFLOW_QDEL", "qdel"),
            qstat=os.getenv("REFLOW_QSTAT", "qstat"),
            python=python,
            config=cfg,
        )

    def submit(self, resources: JobResources, command: list[str]) -> str:
        cmd = self.build_submit(resources, command)
        if self.mode == "dry-run":
            logger.info("DRY-RUN: %s", " ".join([*self.prefix, *cmd]))
            return "DRYRUN"
        logger.debug("qsub: %s", " ".join(cmd))
        output = self._run(cmd).stdout
        # qsub returns a job ID like "12345.server" — take the numeric part.
        job_id = output.split(".")[0].strip()
        logger.info("Submitted job %s", job_id)
        return job_id

    def cancel(self, job_id: str) -> None:
        if job_id == "DRYRUN":
            return
        self._cancel([self.qdel, job_id])

    def job_state(self, job_id: str) -> str | None:
        if job_id == "DRYRUN":
            return None
        try:
            output = self._run(
                [self.qstat, "-f", "-x", job_id],
            ).stdout
        except (ExecutorError, FileNotFoundError):
            return None
        # Parse "job_state = X" from qstat -f output.
        m = re.search(r"job_state\s*=\s*(\S+)", output)
        if m is None:
            return None
        state = m.group(1).upper()
        _STATE_MAP = {
            "Q": "PENDING",
            "H": "PENDING",
            "W": "PENDING",
            "R": "RUNNING",
            "E": "RUNNING",
            "T": "RUNNING",
            "F": "COMPLETED",
            "C": "COMPLETED",
            "S": "SUSPENDED",
        }
        return _STATE_MAP.get(state, state)

    def job_status(self, job_id: str) -> ElementState:
        """Ask ``qstat -f`` (live jobs only) whether *job_id* is alive.

        A job ``qstat`` calls unknown or finished has ended.  Finished
        jobs PBS still shows (Torque ``C``, PBS Pro ``F``/``X``) count as
        ended too.  Array parents in state ``B`` (begun) are running.
        """
        if job_id == "DRYRUN":
            return ElementState(JobStatus.ENDED, "dry-run")
        try:
            output = self._run([self.qstat, "-f", job_id], check=False)
        except OSError:
            return ElementState(JobStatus.UNKNOWN, "qstat failed")
        if output.returncode != 0:
            message = (output.stderr + output.stdout).lower()
            if "unknown job" in message or "has finished" in message:
                return ElementState(JobStatus.ENDED)
            return ElementState(JobStatus.UNKNOWN, "qstat failed")
        m = re.search(r"job_state\s*=\s*(\w)", output.stdout)
        if m is None:
            return ElementState(JobStatus.UNKNOWN)
        return _pbs_status(m.group(1).upper())

    def job_states(self, job_id: str) -> JobStates:
        """Ask ``qstat -f -x`` how *job_id* stands, or how it ended.

        ``-x`` includes finished jobs while the server keeps their history
        (``job_history_enable``; PBS Pro and OpenPBS). A finished job says
        how it ended by its ``Exit_status``: ``COMPLETED``, ``FAILED``,
        ``CANCELLED`` (deleted), ``TIMEOUT`` (walltime) or
        ``OUT_OF_MEMORY``. A job the server no longer knows has ended, how
        is unknown. A queued job's reason is the scheduler's ``comment``.
        Array jobs are answered for the whole array.
        """
        if job_id == "DRYRUN":
            return JobStates()
        try:
            output = self._run([self.qstat, "-f", "-x", job_id], check=False)
        except OSError:
            return JobStates()
        if output.returncode != 0:
            message = (output.stderr + output.stdout).lower()
            if "unknown job" in message or "has finished" in message:
                return JobStates({None: ElementState(JobStatus.ENDED)})
            return JobStates()
        return JobStates({None: pbs_job_state(qstat_attributes(output.stdout))})

    def dependency_options(self, job_ids: list[str]) -> dict[str, str]:
        """PBS dependency: ``-W depend=afterany:ID1:ID2``."""
        return {"depend": "afterany:" + ":".join(job_ids)}

    def build_submit(self, resources: JobResources, command: list[str]) -> list[str]:
        """Return the submit command for *command*, without `prefix`."""
        return self._build_qsub(resources, command)

    def _build_qsub(
        self,
        resources: JobResources,
        command: list[str],
    ) -> list[str]:
        parts: list[str] = [
            self.qsub,
            "-N",
            resources.job_name,
            "-l",
            f"ncpus={resources.cpus}",
            "-l",
            f"walltime={hms(resources.time_limit)}",
            "-l",
            f"mem={memory_in(resources.mem, _PBS_MEMORY_UNITS)}",
        ]
        if resources.array:
            parts.extend([self.array_flag, resources.array])
        # Relative paths would be taken from qsub's directory, not workdir.
        output = resources.in_workdir(resources.output_path)
        error = resources.in_workdir(resources.error_path)
        if output is not None:
            parts.extend(["-o", str(output)])
        if error is not None:
            parts.extend(["-e", str(error)])

        # Keys are normalized: "partition" → "queue", internals stripped.
        for key, value in self._normalize_options(resources.submit_options).items():
            if key == "depend":
                parts.extend(["-W", f"depend={value}"])
            elif key == "queue":
                parts.extend(["-q", str(value)])
            elif key == "account":
                parts.extend(["-A", str(value)])
            else:
                parts.extend(_render_pbs_option(key, value))

        parts.append("--")
        if resources.workdir is not None:
            # qsub can't set the directory a job starts in: the job does.
            parts.extend(["/bin/sh", "-c", 'cd "$1" && shift && exec "$@"', "sh"])
            parts.append(str(resources.workdir))
        parts.extend(command)
        return parts


#: qsub's memory units, in KiB.
_PBS_MEMORY_UNITS = {"kb": 1, "mb": 1024, "gb": 1024**2, "tb": 1024**3}


def _render_pbs_option(key: str, value: object) -> list[str]:
    """Render a submit option for qsub, whose options are single letters.

    A single letter is that option (``{"p": 10}`` -> ``-p 10``, ``True``
    alone: ``-V``); any other name is a resource (``{"place": "scatter"}``
    -> ``-l place=scatter``).
    """
    if value is None or value is False:
        return []
    if len(key) == 1:
        return [f"-{key}"] if value is True else [f"-{key}", str(value)]
    return ["-l", f"{key}={value}"]


def qstat_attributes(text: str) -> dict[str, str]:
    """Return the ``name = value`` attributes of one job in ``qstat -f``.

    Long values wrap onto lines that start with a tab.
    """
    attributes: dict[str, str] = {}
    name = ""
    for line in text.splitlines():
        if line.startswith("\t") and name:
            attributes[name] += line.strip()
            continue
        key, sep, value = line.strip().partition(" = ")
        if sep:
            name = key
            attributes[name] = value
    return attributes


_PBS_WORDS = {
    "Q": "QUEUED",
    "H": "HELD",
    "W": "WAITING",
    "T": "TRANSIT",
    "S": "SUSPENDED",
    "U": "SUSPENDED",
    "R": "RUNNING",
    "E": "EXITING",
    "B": "RUNNING",
}
#: Exit_status values PBS sets itself (JOB_EXEC_KILL_*).
_PBS_KILLED = {-29: "TIMEOUT", -27: "OUT_OF_MEMORY", -26: "OUT_OF_MEMORY"}


def pbs_job_state(attributes: dict[str, str]) -> ElementState:
    """Return the state of a job from its ``qstat -f -x`` *attributes*.

    >>> pbs_job_state({"job_state": "F", "Exit_status": "0"})
    ElementState(status=<JobStatus.ENDED: 'ENDED'>, reason='COMPLETED')
    >>> pbs_job_state({"job_state": "F", "Exit_status": "-29"}).reason
    'TIMEOUT'
    """
    code = attributes.get("job_state", "").upper()
    if code in _PBS_ENDED:
        return ElementState(JobStatus.ENDED, _pbs_outcome(attributes))
    state = _pbs_status(code)
    if state.status is JobStatus.QUEUED:
        why = attributes.get("comment") or _PBS_WORDS[code]
        return ElementState(JobStatus.QUEUED, why)
    return ElementState(state.status, _PBS_WORDS.get(code, code))


#: ``substate`` of a finished job that was deleted (JOB_SUBSTATE_TERMINATED).
_PBS_TERMINATED = "91"


def _pbs_outcome(attributes: dict[str, str]) -> str:
    """How a finished job ended, from its ``substate`` and ``Exit_status``."""
    if attributes.get("substate", "").strip() == _PBS_TERMINATED:
        return "CANCELLED"  # qdel, before or while it ran
    deleted = "delete" in attributes.get("comment", "").lower()
    try:
        status = int(attributes["Exit_status"])
    except (KeyError, ValueError):
        return "CANCELLED" if deleted else ""
    if status == 0:
        return "COMPLETED"
    if status in _PBS_KILLED:
        return _PBS_KILLED[status]
    if status > 256 and deleted:  # killed by a signal (256 + signal), by qdel
        return "CANCELLED"
    return "FAILED"


_PBS_QUEUED = frozenset("QHWTSU")
_PBS_RUNNING = frozenset("REB")
_PBS_ENDED = frozenset("FXC")


def _pbs_status(code: str) -> ElementState:
    """Map a PBS/Torque one-letter ``job_state`` to an `ElementState`."""
    if code in _PBS_QUEUED:
        return ElementState(JobStatus.QUEUED, code)
    if code in _PBS_RUNNING:
        return ElementState(JobStatus.RUNNING, code)
    if code in _PBS_ENDED:
        return ElementState(JobStatus.ENDED, code)
    return ElementState(JobStatus.UNKNOWN, code)
