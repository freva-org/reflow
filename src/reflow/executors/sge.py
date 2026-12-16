"""SGE / UGE executor for reflow.

Supports Sun/Oracle Grid Engine, Univa Grid Engine, and
Open Grid Scheduler.  Uses ``qsub``/``qdel``/``qstat`` with
SGE-specific flag semantics (``-t`` for arrays,
``-hold_jid`` for dependencies).

# Note:

SGE shares command names (``qsub``, ``qdel``, ``qstat``) with PBS
but the flag syntax is different.  This executor must not be
confused with [`reflow.executors.pbs.PBSExecutor`][reflow.executors.pbs.PBSExecutor].

"""

from __future__ import annotations

import logging
import os
import re
import shlex
import sys
from collections.abc import Sequence

from ..config import Config
from . import ElementState, Executor, JobResources, JobStates, JobStatus
from .units import hms, memory_in
from .util import ExecutorError, Runner

# Executor._run looks run_cmd up in this module, so tests can patch it.
from .util import run_cmd as run_cmd  # noqa: F401

logger = logging.getLogger(__name__)


class SGEExecutor(Executor):
    """Submit, cancel, and query SGE / UGE jobs.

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
    python : str
        Python interpreter for worker jobs.
    config : Config or None
        User configuration.

    """

    #: ``denied: job "123" does not exist`` (from memory: no SGE to test on).
    cancel_gone_messages = ("does not exist",)

    array_index_env_var: str = "SGE_TASK_ID"
    _internal_keys: frozenset[str] = frozenset(
        {"python", "qsub", "qdel", "qstat", "qacct", "mode"}
    )
    # SGE calls it "queue"; accept "partition" from Slurm users.
    # Also normalize Slurm-style "dependency" to SGE's "hold_jid".
    _KEY_ALIASES: dict[str, str] = {"partition": "queue"}

    def __init__(
        self,
        mode: str = "qsub",
        qsub: str = "qsub",
        qdel: str = "qdel",
        qstat: str = "qstat",
        python: str = "",
        config: Config | None = None,
        *,
        runner: Runner | None = None,
        prefix: Sequence[str] = (),
        qacct: str = "qacct",
    ) -> None:
        self.mode = mode
        self.qsub = qsub
        self.qdel = qdel
        self.qstat = qstat
        self.qacct = qacct
        super().__init__(python=python, config=config, runner=runner, prefix=prefix)

    @classmethod
    def from_environment(cls, config: Config | None = None) -> SGEExecutor:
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
        output = self._run(cmd).stdout.strip()
        # SGE qsub output varies:
        # "Your job 12345 ("name") has been submitted"
        # "Your job-array 12345.1-10:1 ("name") has been submitted"
        m = re.search(r"(?:job|job-array)\s+(\d+)", output)
        if m is None:
            logger.warning("Could not parse qsub output: %s", output)
            return output.split()[0] if output else output
        job_id = m.group(1)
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
                [self.qstat, "-j", job_id],
            ).stdout
        except ExecutorError:
            # Job no longer in qstat — likely completed or removed.
            return self._check_qacct(job_id)
        except FileNotFoundError:
            return None
        # If qstat returns successfully the job is still active.
        # Parse the state from the output.
        m = re.search(r"^job_state\s+\d+:\s*(\S+)", output, re.MULTILINE)
        if m is not None:
            state = m.group(1).lower()
            if "r" in state:
                return "RUNNING"
            if "q" in state or "w" in state or "h" in state:
                return "PENDING"
            if "e" in state:
                return "FAILED"
        return "RUNNING"  # default: still in qstat → running

    def job_status(self, job_id: str) -> ElementState:
        """Ask ``qstat -j`` whether *job_id* is still in the queue.

        ``qstat -j`` succeeds only while some task of the job is queued
        or running; "do not exist" means it has ended.  A job in an error
        state (``Eqw``) stays in the queue and so counts as queued.
        """
        if job_id == "DRYRUN":
            return ElementState(JobStatus.ENDED, "dry-run")
        try:
            output = self._run([self.qstat, "-j", job_id], check=False)
        except OSError:
            return ElementState(JobStatus.UNKNOWN, "qstat failed")
        if output.returncode != 0:
            if "do not exist" in (output.stderr + output.stdout).lower():
                return ElementState(JobStatus.ENDED)
            return ElementState(JobStatus.UNKNOWN, "qstat failed")
        codes = re.findall(r"^job_state\s+\d+:\s*(\S+)", output.stdout, re.MULTILINE)
        if any("r" in c or "t" in c for c in codes):
            return ElementState(JobStatus.RUNNING, codes[0])
        return ElementState(JobStatus.QUEUED, codes[0] if codes else "")

    def _check_qacct(self, job_id: str) -> str | None:
        """Fall back to qacct for completed jobs."""
        try:
            output = self._run(
                [self.qacct, "-j", job_id],
            ).stdout
        except (ExecutorError, FileNotFoundError):
            return None
        m = re.search(r"^exit_status\s+(\d+)", output, re.MULTILINE)
        if m is not None:
            return "COMPLETED" if m.group(1) == "0" else "FAILED"
        return "COMPLETED"

    def job_states(self, job_id: str) -> JobStates:
        """Ask ``qstat -j``, then ``qacct -j``, how *job_id* stands or ended.

        While the job is in the queue, ``qstat -j`` says whether it runs.
        Once it has left, the accounting file says how it ended:
        ``COMPLETED``, ``FAILED`` (non-zero exit), ``CANCELLED``
        (``deleted_by``), ``KILLED`` (by a signal) or ``LIMIT_EXCEEDED``
        (``h_rt``, ``h_cpu`` or ``h_vmem``). Until the record is written,
        or for a job deleted before it ran, the job has ended, how is
        unknown. Not tried on a real Grid Engine.
        """
        if job_id == "DRYRUN":
            return JobStates()
        live = self.job_status(job_id)
        if live.status is not JobStatus.ENDED:
            return JobStates({None: live} if live.active else {})
        try:
            output = self._run([self.qacct, "-j", job_id], check=False)
        except OSError:
            return JobStates({None: ElementState(JobStatus.ENDED)})
        if output.returncode != 0:
            return JobStates({None: ElementState(JobStatus.ENDED)})
        return JobStates({None: sge_outcome(qacct_fields(output.stdout))})

    def dependency_options(self, job_ids: list[str]) -> dict[str, str]:
        """SGE dependency: ``-hold_jid ID1,ID2``."""
        return {"hold_jid": ",".join(job_ids)}

    def build_submit(self, resources: JobResources, command: list[str]) -> list[str]:
        """Return the submit command for *command*, without `prefix`."""
        return self._build_qsub(resources, command)

    def _build_qsub(
        self,
        resources: JobResources,
        command: list[str],
    ) -> list[str]:
        parts: list[str] = [self.qsub, "-N", resources.job_name]
        if resources.cpus > 1:
            # A parallel environment named smp must exist for more than one.
            parts.extend(["-pe", "smp", str(resources.cpus)])
        per_slot = memory_in(resources.mem, _SGE_MEMORY_UNITS, per=resources.cpus)
        parts.extend(["-l", f"h_rt={hms(resources.time_limit)}"])
        parts.extend(["-l", f"h_vmem={per_slot}"])  # h_vmem is per slot
        if resources.workdir is not None:
            parts.extend(["-wd", str(resources.workdir)])
        else:
            parts.append("-cwd")
        parts.append("-V")  # Export current environment.
        if resources.array:
            # SGE array: -t 0-9 or -t 1,3,7
            parts.extend(["-t", resources.array])
        output = resources.in_workdir(resources.output_path)
        error = resources.in_workdir(resources.error_path)
        if output is not None:
            parts.extend(["-o", str(output)])
        if error is not None:
            parts.extend(["-e", str(error)])

        for key, value in self._normalize_options(resources.submit_options).items():
            if key == "hold_jid":
                parts.extend(["-hold_jid", str(value)])
            elif key == "queue":
                parts.extend(["-q", str(value)])
            elif key == "account":
                parts.extend(["-A", str(value)])
            elif key == "dependency":
                # Slurm-style dependency key — translate to hold_jid.
                # Strip "afterany:" prefix if present.
                raw = str(value)
                if raw.startswith("afterany:"):
                    raw = raw[len("afterany:") :]
                parts.extend(["-hold_jid", raw.replace(":", ",")])
            else:
                parts.extend(self._render_dash_option(key, value))

        # SGE executes a script, not a wrapped command.
        # Use -b y (binary mode) to run an inline command.
        parts.extend(["-b", "y"])
        parts.append(shlex.join(command))
        return parts


#: qsub's memory units, in KiB.
_SGE_MEMORY_UNITS = {"K": 1, "M": 1024, "G": 1024**2}


def qacct_fields(text: str) -> dict[str, str]:
    """Return the fields of the last record in ``qacct -j`` output."""
    fields: dict[str, str] = {}
    for line in text.splitlines():
        if line.startswith("====="):
            fields = {}  # a job run more than once: keep the last record
            continue
        name, _, value = line.strip().partition(" ")
        if name:
            fields[name] = value.strip()
    return fields


def sge_outcome(fields: dict[str, str]) -> ElementState:
    """How a job ended, from its accounting record's *fields*.

    >>> sge_outcome({"failed": "0", "exit_status": "0"}).reason
    'COMPLETED'
    >>> sge_outcome({"failed": "37  : h_rt limit", "exit_status": "137"}).reason
    'LIMIT_EXCEEDED'
    """
    failed = fields.get("failed", "0").split(":", 1)[0].strip()
    exit_status = fields.get("exit_status", "0").strip()
    deleted_by = fields.get("deleted_by", "").strip()
    if deleted_by and deleted_by.upper() != "NONE":
        reason = "CANCELLED"
    elif failed == "37":
        reason = "LIMIT_EXCEEDED"
    elif failed == "100":
        reason = "KILLED"
    elif failed == "0" and exit_status == "0":
        reason = "COMPLETED"
    else:
        reason = "FAILED"
    return ElementState(JobStatus.ENDED, reason)
