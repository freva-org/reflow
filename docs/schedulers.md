# Scheduler backends

Reflow supports five workload managers out of the box.  You write
scheduler-agnostic configuration and reflow translates to the correct
flags at submission time.

## Supported backends

| Backend | `mode` value | Submit | Cancel | Status | Array flag |
|---------|-------------|--------|--------|--------|-----------|
| Slurm | `sbatch` (default) | `sbatch` | `scancel` | `sacct` | `--array` |
| PBS Pro / Torque | `qsub-pbs` | `qsub` | `qdel` | `qstat` | `-J` (Pro) / `-t` (Torque) |
| LSF | `bsub` | `bsub` | `bkill` | `bjobs` | `-J "name[…]"` |
| SGE / UGE | `qsub-sge` | `qsub` | `qdel` | `qstat` | `-t` |
| Flux | `flux` | `flux submit` | `flux cancel` | `flux jobs` | `--cc` |

Use `dry-run` as the mode to log commands without submitting (useful
for testing on a laptop).

## Choosing a backend

### Via config file

```toml
# ~/.config/reflow/config.toml
[executor]
mode = "qsub-pbs"
```

### Via environment variable

```bash
export REFLOW_MODE=bsub
python pipeline.py submit --run-dir /scratch/run1 --start 2025-01-01
```

### Via Python

```python
# Shorthand string
run = wf.submit(run_dir="/scratch/run1", executor="pbs", start="2025-01-01")

# Explicit instance
from reflow import PBSExecutor
exc = PBSExecutor(qsub="/opt/pbs/bin/qsub", array_flag="-t")
run = wf.submit(run_dir="/scratch/run1", executor=exc, start="2025-01-01")
```

Supported shorthand strings: `"local"`, `"pbs"`, `"lsf"`, `"sge"`,
`"flux"`.

## Scheduler-agnostic configuration

Users never need to know which scheduler is active.  Reflow
normalises keys automatically:

- `partition` and `queue` are treated as synonyms.
- `account` works on every backend.

```toml
[executor.submit_options]
partition = "compute"    # → --partition on Slurm, -q on PBS/LSF/SGE, --queue on Flux
account  = "my_project"  # → --account on Slurm, -A on PBS/SGE, -G on LSF
signal   = "B:INT@60"    # pre-termination signal
```

A PBS user can write `queue = "batch"` and switch to Slurm later
without changing their config — reflow maps `queue` to `--partition`
on Slurm.

### How normalisation works

Each executor declares a `_KEY_ALIASES` mapping.  Before rendering
CLI flags, `_normalize_options()` rewrites alias keys to the
backend's native vocabulary:

| Backend | `partition` → | `queue` → |
|---------|--------------|----------|
| Slurm | `partition` (native) | → `partition` |
| PBS | → `queue` | `queue` (native) |
| LSF | → `queue` | `queue` (native) |
| SGE | → `queue` | `queue` (native) |
| Flux | → `queue` | `queue` (native) |

When both the alias and the native key are present, the native key
wins.

## Limits and the work directory

Give `mem`, `time_limit` and `workdir` once; each backend writes them
its own way.  Memory is a whole number with an optional unit `K`, `M`,
`G` or `T` (powers of 1024; no unit means megabytes).  Time is minutes,
`MM:SS`, `HH:MM:SS`, `D-HH`, `D-HH:MM` or `D-HH:MM:SS`.

```python
JobResources(cpus=4, mem="8G", time_limit="1-00:00:00", workdir=Path("/work/run"))
```

| Backend | Memory | Time | Work directory |
|---------|--------|------|----------------|
| Slurm | `--mem 8G` | `--time 1-00:00:00` | `--chdir /work/run` |
| PBS | `-l mem=8gb` | `-l walltime=24:00:00` | the job runs `cd` first (qsub has no option) |
| LSF | `-M 8GB` | `-W 24:00` | `-cwd /work/run` |
| SGE | `-l h_vmem=2G` (per slot) | `-l h_rt=24:00:00` | `-wd /work/run` |
| Flux | – | `-t 86400s` | `--cwd=/work/run` |

Amounts are rounded up, never down.  On PBS, LSF and SGE a relative
`output_path` or `error_path` is taken from `workdir`, as Slurm does;
otherwise the scheduler would take it from the submitting directory.
SGE asks for the parallel environment `smp` only for more than one CPU.
PBS submit options with a one-letter name are qsub's own options
(`{"p": 10}` → `-p 10`); any other name is a resource
(`{"place": "scatter"}` → `-l place=scatter`).  LSF and SGE take every
option with one dash (`{"R": "span[hosts=1]"}` → `-R span[hosts=1]`,
`{"app": "big"}` → `-app big`); Slurm and Flux their long options
(`{"qos": "express"}` → `--qos express`).

## Custom command paths

Override scheduler binary paths when they are not on `$PATH`:

```toml
[executor]
mode = "qsub-pbs"

# PBS-specific
qsub  = "/opt/pbs/bin/qsub"
qdel  = "/opt/pbs/bin/qdel"
qstat = "/opt/pbs/bin/qstat"
```

Or via environment variables:

```bash
export REFLOW_QSUB=/opt/pbs/bin/qsub
export REFLOW_QDEL=/opt/pbs/bin/qdel
```

## Environment variables

All config values can be overridden with `REFLOW_*` environment
variables:

| Variable | Effect |
|----------|--------|
| `REFLOW_MODE` | Scheduler backend |
| `REFLOW_PYTHON` | Python interpreter for worker jobs |
| `REFLOW_PARTITION` | Default partition / queue |
| `REFLOW_ACCOUNT` | Default account / project |
| `REFLOW_SBATCH`, `REFLOW_SCANCEL`, `REFLOW_SACCT` | Slurm command paths |
| `REFLOW_QSUB`, `REFLOW_QDEL`, `REFLOW_QSTAT` | PBS / SGE command paths |
| `REFLOW_BSUB`, `REFLOW_BKILL`, `REFLOW_BJOBS` | LSF command paths |
| `REFLOW_FLUX` | Flux command path |

## Dependency chaining

Each executor knows how to express job dependencies in its scheduler's
native syntax.  The dispatch loop calls `executor.dependency_options()`
to build the dependency specification for follow-up dispatch jobs:

| Backend | Dependency syntax |
|---------|------------------|
| Slurm | `--dependency=afterany:ID1:ID2` |
| PBS | `-W depend=afterany:ID1:ID2` |
| LSF | `-w "ended(ID1) && ended(ID2)"` |
| SGE | `-hold_jid ID1,ID2` |
| Flux | `--dependency=afterany:ID1 --dependency=afterany:ID2` (one per job) |

## Asking whether a job is still alive

Some decisions need one answer from the scheduler: is this job still
queued or running, or has it ended?  `executor.job_status(job_id)`
asks the live queue, so it works without an accounting database:

| Backend | Command | "Ended" when |
|---------|---------|--------------|
| Slurm | `squeue -j ID -r` | not listed, or "Invalid job id" |
| PBS / Torque | `qstat -f ID` | "Unknown Job Id", "Job has finished", or state `F`/`X`/`C` |
| LSF | `bjobs -o stat ID` | "is not found", or every element `DONE`/`EXIT` |
| SGE / UGE | `qstat -j ID` | "do not exist" |
| Flux | `flux jobs -a ID…` | every job `INACTIVE`, or reported unknown |
| Local | – | always (local jobs run synchronously) |

The answer is `QUEUED` or `RUNNING` if any array element may still
run, `ENDED` once the scheduler no longer holds the job, and `UNKNOWN`
if the command itself failed (scheduler down, command missing).
reflow treats `UNKNOWN` as "may still be running" and never acts on
it.

`executor.job_states(job_id)` also says how a job ended, in the same
words on every backend where the scheduler tells: `COMPLETED`,
`FAILED`, `CANCELLED`, `TIMEOUT`, `OUT_OF_MEMORY`.

| Backend | Command | How it ended |
|---------|---------|--------------|
| Slurm | `sacct`, then `squeue --states=all` | Slurm's own state (`NODE_FAIL`, `PREEMPTED`, ...) |
| PBS | `qstat -f -x ID` | `Exit_status` and `substate`; needs `job_history_enable` on the server |
| LSF | `bjobs -a -o "stat exit_code exit_reason pend_reason" ID` | `DONE`, or the reason of an `EXIT` |
| SGE | `qstat -j ID`, then `qacct -j ID` | `failed`, `exit_status`, `deleted_by`; `KILLED`, `LIMIT_EXCEEDED` |
| Flux | `flux jobs -a ID` | Flux's result (`CANCELED`) |

A job the scheduler no longer knows has ended, with no reason.  PBS
was tried against OpenPBS 23.06; LSF and SGE only against recorded
output.

## Running scheduler commands for someone else

Every scheduler command an executor runs (submit, cancel, every state
query, PBS's `qstat --version`) goes through one *runner*, behind an
optional *prefix*.  A service that submits on behalf of users can so
run them as the user, for example with a sudo rule:

```python
from reflow.executors.slurm import SlurmExecutor

executor = SlurmExecutor(
    sbatch="/usr/bin/sbatch",
    scancel="/usr/bin/scancel",
    squeue="/usr/bin/squeue",
    sacct="/usr/bin/sacct",
)
as_jane = executor.with_prefix(["sudo", "-n", "-u", "jane", "--"])
job_id = as_jane.submit(resources, ["/sw/bin/plugin-runner", "--run", "42"])
as_jane.cancel(job_id)   # runs: sudo -n -u jane -- /usr/bin/scancel <id>
```

- `with_prefix` returns a cheap copy; nothing is queried again (PBS keeps
  its detected variant).  The prefix can also be given to the
  constructor (`prefix=[...]`).
- Absolute command paths let a sudoers rule allow exactly those
  commands; `-n` makes sudo fail instead of asking for a password.  A
  refused command counts like any other failed one: `submit` and
  `cancel` raise `ExecutorError`, state queries answer `UNKNOWN`.
- `cancel` raises `ExecutorError` when the scheduler refuses, e.g. for
  another user's job, and is quiet when the job has already ended or the
  scheduler no longer knows it (each backend recognises its scheduler's
  message for that).  `cancel_many`, which the workflow engine uses, is
  best effort: it logs a refusal and goes on.
- `build_submit(resources, command)` returns the command `submit` would
  run (without the prefix), for logging, auditing or a dry run.
- `runner=` replaces how commands run (default `run_cmd`): any callable
  `runner(cmd, *, check=True) -> CommandResult` that raises
  `ExecutorError` on a non-zero exit when `check` is true, for example
  one that runs commands over ssh, or records them in tests.

The executor methods are synchronous.  From async code, call them in a
thread:

```python
job_id = await asyncio.to_thread(as_jane.submit, resources, command)
```

## Array index resolution

Inside a running array job, each scheduler sets a different
environment variable for the array task index.  Reflow checks all
known variables in priority order:

1. `SLURM_ARRAY_TASK_ID`
2. `PBS_ARRAY_INDEX` / `PBS_ARRAYID`
3. `LSB_JOBINDEX`
4. `SGE_TASK_ID`
5. `FLUX_JOB_CC`

The first valid integer wins.  This means workflows are portable
across schedulers without code changes.

## PBS Pro vs Torque

The PBS executor auto-detects the variant from `qstat --version`
output:

- **PBS Pro / OpenPBS** → uses `-J` for array jobs
- **Torque** → uses `-t` for array jobs

You can override this with `array_flag="-t"` when constructing
the executor manually.

## Flux arrays

Flux has no array job.  `flux submit --cc=0-9` creates ten separate
jobs, one per index, each with the index in `FLUX_JOB_CC`.  reflow
handles this as follows:

- Array jobs are named `<name>.{cc}`, so each element's name ends in
  its index (`wf-convert.0`, `wf-convert.1`, …).
- reflow keeps every element's job id.  Each array instance stores its
  own id, so `cancel` and status checks reach every element, not only
  the last one submitted.
- The follow-up dispatch job waits for every element: one
  `--dependency=afterany:ID` per element, since Flux takes one id per
  `--dependency`.
- `flux cancel` is called once per 200 ids rather than once per job.
- `array_parallelism` has no Flux equivalent and is ignored with a
  warning.  Use `[executor] max_submit_jobs` (waves) to limit how many elements
  are in the queue at once.

A very large array gives the follow-up dispatch job one dependency per
element.  If that becomes a problem, split the work into waves with
`max_submit_jobs`.

## The `LocalExecutor`

For testing without a scheduler, use the local executor:

```python
run = wf.submit(run_dir="/tmp/test", executor="local", start="2025-01-01")
```

It runs tasks as local subprocesses.  Array jobs execute sequentially.

## Dispatch job resources

The internal dispatch/coordinator job has its own resource defaults:

```toml
[dispatch]
cpus = 1
time = "00:10:00"
mem  = "1G"
partition = "my_partition"
account   = "my_account"
```
