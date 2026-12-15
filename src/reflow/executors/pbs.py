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
from . import ElementState, Executor, JobResources, JobStatus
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
        if "pbs pro" in combined or "openpbs" in combined:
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
            f"walltime={resources.time_limit}",
            "-l",
            f"mem={resources.mem}",
        ]
        if resources.array:
            parts.extend([self.array_flag, resources.array])
        if resources.output_path is not None:
            parts.extend(["-o", str(resources.output_path)])
        if resources.error_path is not None:
            parts.extend(["-e", str(resources.error_path)])

        # Keys are normalized: "partition" → "queue", internals stripped.
        for key, value in self._normalize_options(resources.submit_options).items():
            if key == "depend":
                parts.extend(["-W", f"depend={value}"])
            elif key == "queue":
                parts.extend(["-q", str(value)])
            elif key == "account":
                parts.extend(["-A", str(value)])
            else:
                parts.extend(self._render_submit_option(key, value))

        parts.append("--")
        parts.extend(command)
        return parts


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
