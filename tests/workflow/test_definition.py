"""Defining workflows: Flow, Workflow, validation, descriptors, options."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Literal
from unittest.mock import patch

import pytest

from reflow import (
    Config,
    Flow,
    JobResources,
    Param,
    Result,
    RunDir,
    SlurmExecutor,
    Workflow,
)
from reflow.flow import JobConfig
from reflow.params import (
    extract_base_type,
    extract_param,
    extract_result,
    get_list_element_type,
    get_literal_values,
    is_list_type,
    is_run_dir,
    unwrap_optional,
)
from reflow.workflow._core import _suggest_name
from reflow.workflow._helpers import (
    make_run_id,
)


class TestFlow:
    """Registering jobs in a Flow, and combining flows."""

    def test_registration(self) -> None:
        f = Flow("test")

        @f.job()
        def a(run_dir: RunDir) -> list[str]:
            return []

        @f.array_job()
        def b(item: Annotated[str, Result(step="a")]) -> str:
            return item

        assert set(f.tasks) == {"a", "b"}

    def test_prefix(self) -> None:
        f = Flow("test")

        @f.job()
        def prepare(run_dir: RunDir) -> list[str]:
            return []

        @f.array_job()
        def convert(item: Annotated[str, Result(step="prepare")]) -> str:
            return item

        tasks, order = f._prefixed_tasks("era5")
        assert "era5_prepare" in tasks
        conv = tasks["era5_convert"]
        for dep in conv.result_deps.values():
            assert dep.steps == ["era5_prepare"]

    def test_duplicate_registration_raises(self) -> None:
        f = Flow("test")

        @f.job()
        def task_a() -> str:
            return "ok"

        with pytest.raises(ValueError, match="already registered"):

            @f.job(name="task_a")
            def task_a_dup() -> str:
                return "dup"

    def test_array_job_without_result_raises(self) -> None:
        f = Flow("test")
        with pytest.raises(ValueError, match="must have at least one"):

            @f.array_job()
            def bad_array(x: str) -> str:
                return x

    def test_custom_name(self) -> None:
        f = Flow("test")

        @f.job(name="custom_name")
        def my_func() -> str:
            return "ok"

        assert "custom_name" in f.tasks
        assert "my_func" not in f.tasks

    def test_prefix_none_returns_copies(self) -> None:
        f = Flow("test")

        @f.job()
        def a() -> str:
            return "ok"

        tasks, order = f._prefixed_tasks(None)
        assert "a" in tasks
        assert tasks["a"] is not f.tasks["a"]  # deep copy

    def test_job_config_properties(self) -> None:
        cfg = JobConfig(
            submit_options={
                "partition": "gpu",
                "account": "acc",
                "mail_user": "u@e",
                "mail_type": "FAIL",
                "signal": "B:INT@60",
            }
        )
        assert cfg.partition == "gpu"
        assert cfg.account == "acc"
        assert cfg.mail_user == "u@e"
        assert cfg.mail_type == "FAIL"
        assert cfg.signal == "B:INT@60"
        assert cfg.extra is cfg.submit_options


class TestSuggestions:
    """A misspelt task or step gets a 'did you mean'."""

    def test_close_match(self) -> None:
        hint = _suggest_name("preprae", {"prepare", "compute", "finalize"})
        assert "prepare" in hint

    def test_no_match(self) -> None:
        hint = _suggest_name("zzzzzzz", {"prepare", "compute"})
        assert hint == ""

    def test_exact_match_not_suggested(self) -> None:
        # If user typo is very close to two names, still returns one
        hint = _suggest_name("comput", {"compute", "compile"})
        assert hint != ""

    def test_works_with_dict(self) -> None:
        hint = _suggest_name("preprae", {"prepare": 1, "compute": 2})
        assert "prepare" in hint

    def test_result_step_typo(self) -> None:
        wf = Workflow("w")

        @wf.job()
        def prepare() -> list[str]:
            return []

        @wf.array_job()
        def compute(item: Annotated[str, Result(step="preprae")]) -> str:
            return item

        with pytest.raises(ValueError, match="Did you mean 'prepare'"):
            wf.validate()

    def test_after_typo(self) -> None:
        wf = Workflow("w")

        @wf.job()
        def step_a() -> str:
            return "ok"

        @wf.job(after=["step_aa"])
        def step_b() -> str:
            return "ok"

        with pytest.raises(ValueError, match="Did you mean 'step_a'"):
            wf.validate()

    def test_no_suggestion_for_unrelated(self) -> None:
        wf = Workflow("w")

        @wf.job()
        def alpha() -> list[str]:
            return []

        @wf.array_job()
        def beta(v: Annotated[str, Result(step="zzzzzzzzz")]) -> str:
            return v

        with pytest.raises(ValueError, match="unknown task") as exc_info:
            wf.validate()
        assert "Did you mean" not in str(exc_info.value)

    def test_topological_order_typo_in_after(self) -> None:
        """_topological_order also gives suggestions."""
        wf = Workflow("w")

        @wf.job()
        def first() -> str:
            return "ok"

        @wf.job(after=["firs"])
        def second() -> str:
            return "ok"

        with pytest.raises(ValueError, match="Did you mean"):
            wf.validate()


class TestWorkflow:
    """Including flows, validating and describing a workflow."""

    def test_include(self) -> None:
        f = Flow("f")

        @f.job()
        def a() -> str:
            return "ok"

        wf = Workflow("w")
        wf.include(f)
        assert "a" in wf.tasks

    def test_include_collision(self) -> None:
        f = Flow("f")

        @f.job()
        def a() -> str:
            return "ok"

        wf = Workflow("w")
        wf.include(f)
        with pytest.raises(ValueError, match="already exists"):
            wf.include(f)

    def test_validate_ok(self) -> None:
        wf = Workflow("w")

        @wf.job()
        def prepare(run_dir: RunDir) -> list[str]:
            return []

        @wf.array_job()
        def convert(item: Annotated[str, Result(step="prepare")]) -> str:
            return item

        wf.validate()

    def test_validate_type_error(self) -> None:
        wf = Workflow("w")

        @wf.job()
        def prepare() -> str:
            return "x"

        @wf.array_job()
        def convert(item: Annotated[str, Result(step="prepare")]) -> str:
            return item

        with pytest.raises(TypeError, match="fan-out"):
            wf.validate()

    def test_cycle(self) -> None:
        wf = Workflow("w")

        @wf.job(after=["b"])
        def a() -> None:
            pass

        @wf.job(after=["a"])
        def b() -> None:
            pass

        with pytest.raises(ValueError, match="cycle"):
            wf.validate()

    def test_describe(self) -> None:
        wf = Workflow("w")

        @wf.job()
        def a(x: Annotated[str, Param(help="X")], run_dir: RunDir) -> str:
            return "ok"

        manifest = wf.describe()
        assert manifest["name"] == "w"
        assert len(manifest["tasks"]) == 1
        assert manifest["cli_params"][0]["name"] == "x"

    def test_unknown_after_dependency(self) -> None:
        wf = Workflow("w")

        @wf.job(after=["nonexistent"])
        def a() -> None:
            pass

        with pytest.raises(ValueError, match="unknown task"):
            wf.validate()

    def test_unknown_result_step(self) -> None:
        wf = Workflow("w")

        @wf.array_job()
        def a(item: Annotated[str, Result(step="nonexistent")]) -> str:
            return item

        with pytest.raises(ValueError, match="unknown task"):
            wf.validate()

    def test_include_with_prefix(self) -> None:
        f = Flow("f")

        @f.job()
        def prep() -> list[str]:
            return []

        @f.array_job()
        def conv(item: Annotated[str, Result(step="prep")]) -> str:
            return item

        wf = Workflow("w")
        wf.include(f, prefix="era5")
        assert "era5_prep" in wf.tasks
        assert "era5_conv" in wf.tasks
        wf.validate()

    def test_validate_skips_task_when_hints_raises(self) -> None:

        from reflow import Workflow

        wf = Workflow("wf")

        @wf.job()
        def source() -> str:
            return "ok"

        @wf.job()
        def sink(x: Annotated[str, Result(step="source")]) -> str:
            return x

        with patch(
            "reflow.workflow._core.get_type_hints", side_effect=Exception("bad")
        ):
            wf.validate()  # must not raise

    def test_validate_unknown_after_raises(self) -> None:
        from reflow import Workflow

        wf = Workflow("wf")

        @wf.job(after=["nonexistent"])
        def task() -> str:
            return "ok"

        with pytest.raises(ValueError, match="nonexistent"):
            wf.validate()

    def test_validate_upstream_no_return_type_skipped(self) -> None:

        from reflow import Workflow

        wf = Workflow("wf")

        @wf.job()
        def source():  # no return annotation
            return "ok"

        @wf.job()
        def sink(x: Annotated[str, Result(step="source")]) -> str:
            return x

        wf.validate()  # must not raise


class TestDescriptors:
    """Result, Param and the type helpers behind them."""

    def test_result_single(self) -> None:
        r = Result(step="foo")
        assert r.steps == ["foo"]

    def test_result_multi(self) -> None:
        r = Result(steps=["a", "b"])
        assert r.steps == ["a", "b"]

    def test_result_invalid(self) -> None:
        with pytest.raises(ValueError):
            Result(step="a", steps=["b"])
        with pytest.raises(ValueError):
            Result()

    def test_extract_result(self) -> None:
        assert extract_result(Annotated[str, Result(step="x")]) is not None
        assert extract_result(str) is None

    def test_extract_param(self) -> None:
        assert extract_param(Annotated[str, Param(help="h")]) is not None
        assert extract_param(int) is None

    def test_is_run_dir(self) -> None:
        assert is_run_dir(RunDir)
        assert not is_run_dir(str)

    def test_extract_base_type(self) -> None:
        assert extract_base_type(Annotated[int, Param(help="x")]) is int
        assert extract_base_type(str) is str

    def test_unwrap_optional(self) -> None:
        inner, opt = unwrap_optional(str | None)
        assert inner is str and opt

    def test_list_helpers(self) -> None:
        assert get_list_element_type(list[str]) is str
        assert is_list_type(list[int])
        assert not is_list_type(str)

    def test_literal_values(self) -> None:
        vals = get_literal_values(Literal["a", "b", "c"])
        assert vals == ("a", "b", "c")
        assert get_literal_values(str) is None


class TestRunIds:
    """Run ids."""

    def test_make_run_id_format(self) -> None:
        rid = make_run_id("test")
        parts = rid.split("-")
        assert parts[0] == "test"
        assert len(parts) == 3
        assert len(parts[2]) == 4  # short hex


class TestSubmitOptions:
    """Scheduler options from code, configuration and environment."""

    def test_flow_collects_submit_options(self) -> None:
        flow = Flow("sched")

        @flow.job(partition="compute", qos="debug", queue="workq")
        def task() -> str:
            return "ok"

        cfg = flow.tasks["task"].config
        assert cfg.submit_options["partition"] == "compute"
        assert cfg.submit_options["qos"] == "debug"
        assert cfg.submit_options["queue"] == "workq"

    def test_workflow_applies_config_defaults(self, tmp_path: Path) -> None:
        wf = Workflow(
            "sched",
            config=Config(
                {
                    "executor": {
                        "submit_options": {"partition": "cfgpart", "account": "cfgacc"}
                    }
                }
            ),
        )

        @wf.job()
        def task() -> str:
            return "ok"

        resources = wf._single_resources(tmp_path, wf.tasks["task"])
        assert resources.submit_options["partition"] == "cfgpart"
        assert resources.submit_options["account"] == "cfgacc"

    def test_code_submit_options_override_config(self, tmp_path: Path) -> None:
        wf = Workflow(
            "sched",
            config=Config(
                {
                    "executor": {
                        "submit_options": {"partition": "cfgpart", "account": "cfgacc"}
                    }
                }
            ),
        )

        @wf.job(partition="codepart", qos="debug")
        def task() -> str:
            return "ok"

        resources = wf._single_resources(tmp_path, wf.tasks["task"])
        assert resources.submit_options["partition"] == "codepart"
        assert resources.submit_options["qos"] == "debug"
        assert resources.submit_options["account"] == "cfgacc"

    def test_env_overrides_config(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("REFLOW_PARTITION", "envpart")
        monkeypatch.setenv("REFLOW_ACCOUNT", "envacc")
        wf = Workflow(
            "sched",
            config=Config({"executor": {"partition": "cfgpart", "account": "cfgacc"}}),
        )

        @wf.job()
        def task() -> str:
            return "ok"

        resources = wf._single_resources(tmp_path, wf.tasks["task"])
        assert resources.submit_options["partition"] == "envpart"
        assert resources.submit_options["account"] == "envacc"

    def test_slurm_executor_renders_submit_options(self) -> None:
        executor = SlurmExecutor(mode="dry-run")
        resources = JobResources(
            job_name="job",
            submit_options={
                "partition": "compute",
                "qos": "debug",
                "exclusive": True,
                "exclude": ["n1", "n2"],
            },
        )
        cmd = executor._build_sbatch(resources, ["python", "worker.py"])
        assert "--partition" in cmd
        assert "compute" in cmd
        assert "--qos" in cmd
        assert "debug" in cmd
        assert "--exclusive" in cmd
        assert cmd.count("--exclude") == 2
