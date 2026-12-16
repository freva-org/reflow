# Changelog

All notable changes to this project will be documented in this file.
## v2612.1.1
- **Fix: creating the default config from several processes at once.**
  The first use of reflow writes `~/.config/reflow/config.toml`.  When
  several processes started together on an account without it (pytest
  workers, array jobs), all of them could find it missing; one wrote it
  and the others failed with `FileExistsError`, or read a half-written
  file.  The file is now written to a temporary file and linked into
  place, so it appears complete or not at all, and losing the race to
  create it is no longer an error.  `write_example_config(...,
  overwrite=False)` still raises `FileExistsError` for an existing file.
- **Limits and the work directory on every backend.** `mem` and
  `time_limit`, given as Slurm writes them, are translated for PBS
  (`mem=8gb`, `walltime=HH:MM:SS`), LSF (`-M 8GB`, `-W H:MM`), SGE
  (`h_vmem` per slot, `h_rt=HH:MM:SS`) and Flux (`-t 86400s`); they
  were passed on as given, which PBS, LSF and Flux refuse or misread.
  New `JobResources(workdir=...)`: `--chdir` on Slurm, `-cwd` on LSF,
  `-wd` on SGE, `--cwd` on Flux, and on PBS the job changes into it
  itself.  Relative output paths are taken from it everywhere.
- **`job_states` on PBS, LSF and SGE**, which answered `UNKNOWN`: the
  job's state, and how it ended (`COMPLETED`, `FAILED`, `CANCELLED`,
  `TIMEOUT`, `OUT_OF_MEMORY`). PBS reads `qstat -f -x`; a queued job's
  reason is the scheduler's comment.
- PBS: submit options with a one-letter name are qsub options, others
  resources (`-l name=value`); they were written as `--name value`,
  which qsub refuses.  OpenPBS and current PBS Pro (`pbs_version = ...`)
  are no longer taken for Torque (array flag `-J`).
- LSF and SGE: submit options are written with one dash
  (`-R span[hosts=1]`, `-app big`), as bsub and qsub want; they were
  written as `--R ...`.
- SGE: `-pe smp N` only for more than one CPU; `qacct` takes a path
  (`SGEExecutor(qacct=...)`).

## v2612.1.0
- **`cancel` raises when the scheduler refuses** (every backend): a
  refused `scancel`, `qdel`, `bkill` or `flux cancel`, e.g. for another
  user's job, raises `ExecutorError` instead of only logging a warning.
  Cancelling a job that has already ended, or that the scheduler no
  longer knows, stays quiet.  `cancel_many`, which the workflow engine
  uses, is unchanged: best effort, refusals are logged.
- **Fix: Slurm job states while accounting catches up.** `job_states`
  trusted `sacct` alone, which lags behind the controller by a few
  seconds: a running job could read as pending again, and a job that
  ended before accounting recorded it read as ended without a reason.
  Unless `sacct` says every element has ended, reflow now also asks
  `squeue`, which wins for the elements it lists.  Finished jobs still
  take one command.
- Slurm's `squeue` calls (`job_states`, `job_status`) ask for
  `--states=all`, so recently finished jobs are listed with how they
  ended.

## v2612.0.0
- **Run scheduler commands as someone else**: every executor takes
  `prefix=[...]` and `runner=...`, and `executor.with_prefix([...])`
  returns a copy that puts the prefix in front of every scheduler command
  (submit, cancel, every state query, PBS's variant detection), e.g.
  `["sudo", "-n", "-u", "jane", "--"]` for a service that submits on
  behalf of users.  `runner` replaces how commands run (default
  `run_cmd`).  See *Running scheduler commands for someone else*.
- New `Executor.build_submit(resources, command)`: the command `submit`
  runs, without running it.
- Dry runs log the command with its prefix.
- Unchanged without `prefix` and `runner`; patching
  `reflow.executors.<backend>.run_cmd` still works.
- **One active run per target**: `Workflow(..., exclusive=["target"])`
  refuses a new run while another active run (of any workflow using the
  same store) holds the same target.  Claims are released when a run
  finishes, fails or is cancelled.  Claims of runs that have nothing
  queued or running any more are released automatically; this check
  uses `job_status` and so works on every backend.  See
  *One run per target*.
- **Fix: Flux array jobs.** `--cc` creates one job per element, but
  reflow kept only the last id, so `cancel` stopped one element and the
  follow-up dispatch waited for one element only.  reflow now keeps
  every element's id, names elements `<name>.<index>`, writes one
  `--dependency=afterany:ID` per job (the comma form was invalid), and
  cancels in batches.  `array_parallelism` is ignored with a warning,
  since Flux has no such limit.
- New `Executor.job_status(job_id)`: whether a job is still queued or
  running, from the live queue of every backend (`squeue`, `qstat`,
  `bjobs`, `qstat -j`, `flux jobs`).  No accounting database needed.
- **Fix: killed workers no longer leave a run hanging.** A worker killed
  without writing a result (out of memory, time limit, node failure)
  left its instance `SUBMITTED`/`RUNNING` forever.  The follow-up
  dispatch job, which the scheduler only starts after the awaited jobs
  ended, now marks such instances `FAILED` with the scheduler's reason
  where available.  Works on every backend.  `retry` also picks them up
  (via `job_status`).  `REFLOW_RESULT_GRACE` sets how long to wait for
  late result files (default 10 s).
- **Fix: parameters are part of the cache identity.** A task's cache
  identity now includes the `Param` values its function takes (CLI
  parameters and task-local overrides). Before, a task was reused from
  the cache even when called with different parameter values, e.g. a
  changed `--target` returned the previous result. Parameters a task
  does not take, and `RunDir`, are still ignored, so unrelated flags or
  a new run directory keep the cache.
- Local runner and scheduler dispatch now compute the identity through
  one shared helper, so both paths always agree.

## v2604.4.0
- **Improved `runs` command**: shows the last 20 runs by default instead
  of all. New flags `--last N`, `--all`, `--since`, `--until`, and
  `--status` for filtering.
- **Improved `status` command**: failed array elements are now shown
  automatically beneath each task summary. New `--errors` flag prints
  error tracebacks (truncated to 15 lines).
- **Bulk cancel**: `cancel` now accepts multiple run IDs.  A
  confirmation prompt is shown unless `--yes` is passed.
- **Python API**: `run_status()` returns a `failed_instances` key.
  New `cancel_runs()` method on `Workflow`.  `Run.status()` accepts
  an `errors=` parameter.  `store.list_runs()` accepts `limit`,
  `since`, `until`, and `status` keyword arguments.
## v2604.3.0
- Added `--force` and `--force-task` for forcing tasks / all DAG to submit.
## v2604.2.0
- Added suggestions for failure due to typos in the dependency flows.
- Added `broadcast` option to avoid splitting results for array jobs.
- Added local job execution mode without workload manager.
## v2604.1.0
- `@job` decorator can spawn array jobs.
## v2604.0.1
- Initial release
