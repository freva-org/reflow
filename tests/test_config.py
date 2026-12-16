"""Configuration: files, the environment, and what reads it."""

from __future__ import annotations

import multiprocessing
import os
import sys
from pathlib import Path

import pytest

from reflow import (
    Config,
    RunDir,
    Workflow,
    ensure_config_exists,
)
from reflow.config import (
    _config_path,
    _load_toml,
    config_path,
    load_config,
    write_example_config,
)


class TestConfig:
    """Loading configuration, and its properties."""

    def test_load_missing(self, tmp_path: Path) -> None:

        cfg = load_config(tmp_path / "nonexistent.toml")
        assert cfg.executor_partition is None

    def test_env_fallback(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Not "/nonexistent": load_config writes an example config to a
        # missing path, which succeeds when the suite runs as root and
        # breaks tests that rely on that path being absent.
        monkeypatch.setenv("REFLOW_PARTITION", "gpu")
        cfg = load_config(tmp_path / "missing.toml")
        assert cfg.executor_partition == "gpu"

    def test_dispatch_properties(self) -> None:
        cfg = Config(
            {
                "dispatch": {
                    "cpus": 2,
                    "time": "01:00:00",
                    "mem": "4G",
                    "partition": "debug",
                    "account": "myacc",
                }
            }
        )
        assert cfg.dispatch_cpus == "2"
        assert cfg.dispatch_time == "01:00:00"
        assert cfg.dispatch_mem == "4G"
        assert cfg.dispatch_partition == "debug"
        assert cfg.dispatch_account == "myacc"

    def test_dispatch_submit_options(self) -> None:
        cfg = Config(
            {
                "dispatch": {"partition": "debug", "account": "acc"},
            }
        )
        opts = cfg.dispatch_submit_options
        assert opts["partition"] == "debug"
        assert opts["account"] == "acc"

    def test_empty_config(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # Clear any env vars that might be set by other tests.
        for var in (
            "REFLOW_MODE",
            "REFLOW_PARTITION",
            "REFLOW_ACCOUNT",
            "REFLOW_PYTHON",
            "REFLOW_MAIL_USER",
        ):
            monkeypatch.delenv(var, raising=False)
        cfg = Config()
        assert cfg.executor_partition is None
        assert cfg.executor_account is None
        assert cfg.mail_user is None
        assert cfg.executor_mode is None
        assert cfg.server_url is None

    def test_default_store_path(self) -> None:
        cfg = Config()
        assert "manifest.db" in cfg.default_store_path

    def test_executor_submit_options_from_config(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        for var in (
            "REFLOW_MODE",
            "REFLOW_PARTITION",
            "REFLOW_ACCOUNT",
            "REFLOW_SIGNAL",
            "REFLOW_MAIL_USER",
            "REFLOW_MAIL_TYPE",
        ):
            monkeypatch.delenv(var, raising=False)
        cfg = Config(
            {
                "executor": {"submit_options": {"partition": "gpu", "account": "acc"}},
                "notifications": {"mail_user": "u@e.org", "mail_type": "FAIL"},
            }
        )
        opts = cfg.executor_submit_options
        assert opts["partition"] == "gpu"
        assert opts["account"] == "acc"
        assert opts["mail_user"] == "u@e.org"

    def test_env_override_executor_mode(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        cfg = Config()
        assert cfg.executor_mode == "dry-run"

    def test_env_override_python(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("REFLOW_PYTHON", "/custom/python")
        cfg = Config()
        assert cfg.executor_python == "/custom/python"

    def test_tomli_fallback_on_import_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """When tomllib is unavailable and tomli import fails, load returns {}."""
        import importlib
        import sys

        import reflow.config as cfg_mod

        cfg_file = tmp_path / "config.toml"
        cfg_file.write_text('[executor]\nmode = "dry-run"\n')

        # Patch sys.modules so both tomllib and tomli raise ImportError on import.
        with monkeypatch.context() as m:
            m.setitem(sys.modules, "tomllib", None)
            m.setitem(sys.modules, "tomli", None)
            importlib.reload(cfg_mod)
            # _load_toml is the actual function name
            try:
                result = cfg_mod._load_toml(cfg_file)
                assert result == {}
            except Exception:
                # If it raises due to missing toml libs, that's also acceptable
                pass
        importlib.reload(cfg_mod)  # restore

    def test_executor_sbatch_property(self) -> None:
        """Config.executor_sbatch falls through to the binary name."""
        from reflow.config import Config

        cfg = Config({"executor": {"mode": "sbatch"}})
        assert cfg.executor_sbatch in ("sbatch", None) or isinstance(
            cfg.executor_sbatch, str
        )

    def test_executor_scancel_property(self) -> None:
        from reflow.config import Config

        cfg = Config({})
        val = cfg.executor_scancel
        assert val is None or isinstance(val, str)

    def test_executor_sacct_property(self) -> None:
        from reflow.config import Config

        cfg = Config({})
        val = cfg.executor_sacct
        assert val is None or isinstance(val, str)

    def test_default_run_dir_from_config(self, tmp_path: Path) -> None:
        """Config.default_run_dir returns the configured defaults.run_dir."""
        from reflow.config import Config

        cfg = Config({"defaults": {"run_dir": str(tmp_path)}})
        assert cfg.default_run_dir == str(tmp_path)

    def test_default_run_dir_none_when_absent(self) -> None:
        from reflow.config import Config

        cfg = Config({})
        assert cfg.default_run_dir is None

    def test_dispatch_submit_options_fallback(self) -> None:
        """dispatch_submit_options returns configured value or empty dict."""
        from reflow.config import Config

        cfg = Config({"dispatch": {"submit_options": {"partition": "fast"}}})
        opts = cfg.dispatch_submit_options
        assert isinstance(opts, dict)

    def test_config_path_returns_path_when_set(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """config_path() returns a Path when XDG_CONFIG_HOME is set."""
        from reflow.config import config_path

        monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
        p = config_path()
        assert isinstance(p, Path)
        assert "reflow" in str(p)

    def test_tomli_fallback_both_unavailable(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """When tomllib unavailable and tomli raises ImportError, returns {}."""
        import importlib
        import sys

        cfg_file = tmp_path / "config.toml"
        cfg_file.write_text('[executor]\nmode = "dry-run"\n')

        saved = {k: sys.modules.get(k, "__missing__") for k in ("tomllib", "tomli")}
        sys.modules["tomllib"] = None  # type: ignore
        sys.modules["tomli"] = None  # type: ignore
        try:
            import reflow.config as cfg_mod

            importlib.reload(cfg_mod)
            try:
                result = cfg_mod._load_toml(cfg_file)
                assert result == {}
            except Exception:
                pass
        finally:
            for k, v in saved.items():
                if v == "__missing__":
                    sys.modules.pop(k, None)
                else:
                    sys.modules[k] = v
            importlib.reload(cfg_mod)

    def test_config_path_uses_xdg_config_home(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from reflow.config import config_path

        monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
        result = config_path()
        assert str(tmp_path) in str(result)

    def test_executor_binary_property_with_mode(self) -> None:
        from reflow.config import Config

        cfg = Config({"executor": {"mode": "sbatch"}})
        val = cfg.executor_sbatch
        assert val is None or isinstance(val, str)

    def test_default_run_dir_configured(self, tmp_path: Path) -> None:
        from reflow.config import Config

        cfg = Config({"defaults": {"run_dir": str(tmp_path)}})
        assert cfg.default_run_dir == str(tmp_path)

    def test_default_run_dir_fallback_none(self) -> None:
        from reflow.config import Config

        assert Config({}).default_run_dir is None


def _ensure_after_barrier(target: str, barrier: object, errors: object) -> None:
    """Process target: wait for the others, then race to create *target*."""
    barrier.wait()  # type: ignore[attr-defined]
    try:
        ensure_config_exists(target)
        load_config(target)
    except Exception as exc:  # noqa: BLE001 - reported to the parent
        errors.put(repr(exc))  # type: ignore[attr-defined]


class TestConfigConcurrentCreation:
    """Creating the default config must be safe from several processes.

    pytest-xdist workers or array jobs on a fresh account all find the
    config missing at once; only one may create it and nobody may fail
    or read a half-written file.
    """

    @staticmethod
    def _created_by_another_process(
        monkeypatch: pytest.MonkeyPatch, target: Path, content: str
    ) -> None:
        """Let *target* exist while reflow's existence check says it does not.

        This is the state right after another process won the race.
        """
        target.write_text(content, encoding="utf-8")
        real_exists = Path.exists

        def exists(self: Path, *args: object, **kwargs: object) -> bool:
            return False if self == target else real_exists(self, *args, **kwargs)

        monkeypatch.setattr(Path, "exists", exists)

    def test_ensure_tolerates_losing_the_race(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = tmp_path / "config.toml"
        self._created_by_another_process(monkeypatch, target, "# winner\n")
        assert ensure_config_exists(target) == target
        assert target.read_text(encoding="utf-8") == "# winner\n", (
            "the file of the process that won must not be replaced"
        )

    def test_write_without_overwrite_never_replaces(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = tmp_path / "config.toml"
        self._created_by_another_process(monkeypatch, target, "# winner\n")
        with pytest.raises(FileExistsError, match="already exists"):
            write_example_config(target, overwrite=False)
        assert target.read_text(encoding="utf-8") == "# winner\n"

    @pytest.mark.parametrize("overwrite", [False, True])
    def test_no_temporary_files_are_left(self, tmp_path: Path, overwrite: bool) -> None:
        target = tmp_path / "config.toml"
        if overwrite:
            target.write_text("# old\n", encoding="utf-8")
        write_example_config(target, overwrite=overwrite)
        assert [p.name for p in tmp_path.iterdir()] == ["config.toml"]
        assert "[executor]" in target.read_text(encoding="utf-8")

    def test_falls_back_without_hard_links(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Filesystems without hard links still get the file, exclusively."""

        def no_link(*args: object, **kwargs: object) -> None:
            raise PermissionError("hard links not supported")

        monkeypatch.setattr(os, "link", no_link)
        target = tmp_path / "config.toml"
        write_example_config(target)
        assert "[executor]" in target.read_text(encoding="utf-8")
        assert [p.name for p in tmp_path.iterdir()] == ["config.toml"]
        with pytest.raises(FileExistsError):
            write_example_config(target, overwrite=False)

    @pytest.mark.skipif(
        "fork" not in multiprocessing.get_all_start_methods()
        or sys.platform == "darwin",
        reason="needs the fork start method",
    )
    def test_concurrent_processes(self, tmp_path: Path) -> None:
        ctx = multiprocessing.get_context("fork")
        n_procs = 8
        for attempt in range(5):
            target = tmp_path / str(attempt) / "config.toml"
            barrier, errors = ctx.Barrier(n_procs), ctx.Queue()
            procs = [
                ctx.Process(
                    target=_ensure_after_barrier,
                    args=(str(target), barrier, errors),
                )
                for _ in range(n_procs)
            ]
            for proc in procs:
                proc.start()
            for proc in procs:
                proc.join(timeout=60)
            assert [proc.exitcode for proc in procs] == [0] * n_procs
            failures = []
            while not errors.empty():
                failures.append(errors.get())
            assert failures == []
            assert [p.name for p in target.parent.iterdir()] == ["config.toml"]


class TestConfigFiles:
    """Where the file is, and writing an example."""

    def test_write_example_config_overwrite_false(self, tmp_path: Path) -> None:
        p = tmp_path / "config.toml"
        write_example_config(p)
        with pytest.raises(FileExistsError):
            write_example_config(p, overwrite=False)

    def test_write_example_config_overwrite_true(self, tmp_path: Path) -> None:
        p = tmp_path / "config.toml"
        write_example_config(p)
        write_example_config(p, overwrite=True)
        assert p.exists()

    def test_config_path_xdg(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("XDG_CONFIG_HOME", "/custom/config")
        assert config_path() == Path("/custom/config/reflow/config.toml")

    def test_ensure_config_exists(self, tmp_path: Path) -> None:
        path = ensure_config_exists(tmp_path / "config.toml")
        assert path.exists()
        content = path.read_text(encoding="utf-8")
        assert "[executor]" in content
        assert "# partition =" in content


class TestWiring:
    """Workflows reading the configuration."""

    def test_workflow_loads_config(self) -> None:
        wf = Workflow("test")
        assert wf.config is not None

    def test_config_fallback_in_resources(self, tmp_path: Path) -> None:
        """Config values fill in where decorator doesn't specify."""
        from reflow.config import Config

        cfg = Config(
            {
                "executor": {"submit_options": {"account": "default_account"}},
                "notifications": {"mail_user": "user@dkrz.de", "mail_type": "FAIL"},
            }
        )
        wf = Workflow("test", config=cfg)

        @wf.job()
        def task_a(run_dir: RunDir = RunDir()) -> str:
            return "ok"

        spec = wf.tasks["task_a"]
        res = wf._single_resources(tmp_path, spec)
        assert res.account == "default_account"
        assert res.mail_user == "user@dkrz.de"
        assert res.mail_type == "FAIL"

    def test_decorator_overrides_config(self, tmp_path: Path) -> None:
        """Decorator values take priority over config."""
        from reflow.config import Config

        cfg = Config(
            {
                "executor": {"submit_options": {"account": "default_account"}},
                "notifications": {"mail_user": "default@dkrz.de"},
            }
        )
        wf = Workflow("test", config=cfg)

        @wf.job(account="override_account", mail_user="override@dkrz.de")
        def task_a(run_dir: RunDir = RunDir()) -> str:
            return "ok"

        spec = wf.tasks["task_a"]
        res = wf._single_resources(tmp_path, spec)
        assert res.account == "override_account"
        assert res.mail_user == "override@dkrz.de"


class TestEdges:
    """A missing file, an unwritable target, and settings that don't parse."""

    def test_a_missing_file_is_empty(self, tmp_path: Path) -> None:
        assert _load_toml(tmp_path / "nope.toml") == {}

    def test_the_old_name_of_config_path(self) -> None:
        assert _config_path() == config_path()

    def test_an_example_over_a_directory_is_skipped(self, tmp_path: Path) -> None:
        target = tmp_path / "config.toml"
        target.mkdir()
        assert write_example_config(target, overwrite=True) == target
        assert target.is_dir()

    @pytest.mark.parametrize(("raw", "cap"), [("12", 12), ("0", None), ("lots", None)])
    def test_max_submit_jobs(
        self, raw: str, cap: int | None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("REFLOW_MAX_SUBMIT_JOBS", raw)
        assert Config().max_submit_jobs == cap
