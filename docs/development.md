# Development

## Setup

```bash
git clone https://github.com/freva-org/reflow
cd reflow
pip install -e ".[dev]"
```

## Running tests

```bash
pytest -v tests/
tox -e test          # with coverage; fails below 97 %
```

The tests are laid out like `src/reflow/`:

| Where | What |
|---|---|
| `tests/executors/test_<backend>.py` | everything about one scheduler: its submit command, how it answers `job_state`, `job_status` and `job_states` |
| `tests/executors/test_portability.py` | what must hold on every scheduler alike, one table per property: options, dependencies, dry runs, the runner and prefix, cancelling |
| `tests/executors/test_base.py` | `run_cmd`, `JobResources`, the `Executor` base class, picking an executor |
| `tests/workflow/` | defining workflows, parameters, submitting runs, dispatch, `run_local`, the cache, claims, reconciliation |
| `tests/test_*.py` | the store, results, manifest, configuration, the command line, signals, DAG rendering |

Shared helpers are in `tests/helpers.py`: `result()` (what a scheduler
command printed), `Scripted` (a runner that answers each command with the
next scripted answer), `FakeExecutor`, `new_store()`. Fixtures are in
`tests/conftest.py`. Fake the scheduler with a `Scripted` runner
(`SlurmExecutor(runner=Scripted(result("123")))`), not by patching
`run_cmd`.

## Linting and type checking

```bash
ruff check src/
mypy src/reflow
tox -e lint
tox -e types
```

## Building docs

```bash
pip install -e ".[docs]"
mkdocs serve
```

## What to keep stable

At this stage, the most important surfaces to keep stable are:

- public decorator API (`@wf.job()`, `Param`, `Result`, `RunDir`)
- `Run` control surface (`.status()`, `.cancel()`, `.retry()`)
- `Executor` protocol (`.submit()`, `.cancel()`, `.job_state()`, `.dependency_options()`)
- manifest storage behaviour and cache semantics
- CLI subcommand names and flag conventions
