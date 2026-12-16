"""Dispatching: what gets submitted when, cache hits, arrays and waves."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any
from unittest.mock import patch

import pytest

from reflow import (
    Config,
    LocalExecutor,
    Param,
    Result,
    TaskState,
    Workflow,
)
from reflow.cache import compute_output_hash
from reflow.results import ingest_results
from reflow.stores.sqlite import SqliteStore
from reflow.workflow._dispatch import _compress_indices

from ..helpers import new_store, task_states


class _RejectingExecutor(LocalExecutor):
    """Executor whose submit always fails, mimicking sbatch hitting a QOS cap."""

    def submit(self, resources, command):  # type: ignore[override]
        raise RuntimeError(
            "AssocMaxSubmitJobLimit: Batch job submission failed: "
            "Job violates accounting/QOS policy (job submit limit)"
        )


def _array_wf() -> Workflow:
    wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

    @wf.job()
    def source() -> list[str]:
        return ["a", "b", "c"]

    @wf.array_job()
    def process(item: Annotated[str, Result(step="source")]) -> str:
        return item

    wf.validate()
    return wf


class _RecordingExecutor(LocalExecutor):
    """Records each submitted ``--array`` string and returns a fake job id."""

    def __init__(self) -> None:
        super().__init__()
        self.arrays: list[str] = []
        self._n = 0

    def submit(self, resources, command):  # type: ignore[override]
        self.arrays.append(resources.array)
        self._n += 1
        return f"job{self._n}"


def _wf(cap: int, n_items: int) -> tuple[Workflow, int]:
    wf = Workflow(
        "wf",
        config=Config({"executor": {"mode": "dry-run", "max_submit_jobs": cap}}),
    )

    @wf.job()
    def source() -> list[str]:
        return [f"x{i}" for i in range(n_items)]

    @wf.array_job(array_parallelism=4)
    def process(item: Annotated[str, Result(step="source")]) -> str:
        return item

    wf.validate()
    return wf, n_items


def _state_counts(st: SqliteStore) -> dict:
    counts: dict[str, int] = {}
    for r in st.list_task_instances("r1", task_name="process"):
        counts[r["state"]] = counts.get(r["state"], 0) + 1
    return counts


def _complete(st: SqliteStore, indices: list[int]) -> None:
    """Mark the given submitted process indices as SUCCESS (a wave finished)."""
    for idx in indices:
        row = st.get_task_instance("r1", "process", idx)
        st.update_task_success(int(row["id"]), f"out{idx}")


class TestSingleton:
    """Dispatching a task that runs once."""

    def test_singleton_dispatched_to_pending(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def step(x: Annotated[str, Param(help="X")]) -> str:
            return x

        with new_store(tmp_path) as st:
            run_id = wf.submit_run(
                run_dir=tmp_path / "r", store=st, parameters={"x": "hello"}
            )
            instances = st.list_task_instances(run_id)
            assert any(i["task_name"] == "step" for i in instances)

    def test_dispatch_skips_already_submitted(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def step(x: Annotated[str, Param(help="X")]) -> str:
            return x

        with new_store(tmp_path) as st:
            run_id = wf.submit_run(
                run_dir=tmp_path / "r", store=st, parameters={"x": "hello"}
            )
            # Second dispatch call should not create duplicate instances.
            wf.dispatch(run_id, st, tmp_path / "r")
            names = [i["task_name"] for i in st.list_task_instances(run_id)]
            assert names.count("step") == 1

    def test_dispatch_two_step_pipeline(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Dispatch creates array instances once an upstream dep is satisfied."""
        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def prep(x: Annotated[str, Param(help="X")]) -> list[str]:
            return ["a", "b"]

        @wf.array_job()
        def convert(item: Annotated[str, Result(step="prep")]) -> str:
            return item.upper()

        with new_store(tmp_path) as st:
            # submit_run creates the run and inserts a PENDING prep instance.
            run_id = wf.submit_run(
                run_dir=tmp_path / "r", store=st, parameters={"x": "val"}
            )
            # Simulate prep completing: update the existing instance to SUCCESS.
            row = st.get_task_instance(run_id, "prep", None)
            st.update_task_success(int(row["id"]), ["a", "b"])
            assert st.dependency_is_satisfied(run_id, "prep")
            # Now dispatch again — prep is satisfied, convert should be created.
            wf.dispatch(run_id, st, tmp_path / "r")
            instances = st.list_task_instances(run_id, task_name="convert")
            assert len(instances) == 2

    def test_all_deps_satisfied_false(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def upstream() -> str:
            return "ok"

        @wf.job()
        def downstream(x: Annotated[str, Result(step="upstream")]) -> str:
            return x

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            assert not wf._all_deps_satisfied(st, "r1", wf.tasks["downstream"])

    def test_all_deps_satisfied_true(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def upstream() -> str:
            return "ok"

        @wf.job()
        def downstream(x: Annotated[str, Result(step="upstream")]) -> str:
            return x

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid = st.insert_task_instance("r1", "upstream", None, TaskState.SUCCESS, {})
            st.update_task_success(iid, "ok")
            assert wf._all_deps_satisfied(st, "r1", wf.tasks["downstream"])

    def test_dispatch_single_deps_unsatisfied_returns_none(
        self, tmp_path: Path
    ) -> None:
        wf = Workflow("wf")

        @wf.job()
        def upstream() -> str:
            return "ok"

        @wf.job()
        def downstream(x: Annotated[str, Result(step="upstream")]) -> str:
            return x

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            from reflow.executors.local import LocalExecutor

            jid = wf._dispatch_single(
                "r1", tmp_path, wf.tasks["downstream"], st, LocalExecutor()
            )
            assert jid is None

    def test_dispatch_single_cache_hit_returns_none(self, tmp_path: Path) -> None:
        """Cache hit skips submission and returns None."""
        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))
        call_count = {"n": 0}

        @wf.job(cache=True)
        def step(x: Annotated[str, Param(help="X")]) -> str:
            call_count["n"] += 1
            return x

        with new_store(tmp_path) as st:
            wf.run_local(run_dir=tmp_path / "r1", store=st, x="hi")
            assert call_count["n"] == 1
            wf.run_local(run_dir=tmp_path / "r2", store=st, x="hi")
            assert call_count["n"] == 1  # cache hit, not re-executed

    def test_dispatch_single_with_result_dep(self, tmp_path: Path) -> None:
        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def upstream() -> str:
            return "value"

        @wf.job()
        def downstream(x: Annotated[str, Result(step="upstream")]) -> str:
            return x.upper()

        wf.validate()
        with new_store(tmp_path) as st:
            run_id = wf.submit_run(run_dir=tmp_path / "r", store=st, parameters={})
            row = st.get_task_instance(run_id, "upstream", None)
            st.update_task_success(int(row["id"]), "value")
            wf.dispatch(run_id, st, tmp_path / "r")
            inst = st.get_task_instance(run_id, "downstream", None)
            assert inst is not None

    def test_dispatch_single_cache_miss_creates_pending(self, tmp_path: Path) -> None:
        """When no cache hit, _dispatch_single creates a PENDING instance."""
        from unittest.mock import patch

        from reflow.executors.util import CommandResult

        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def step(x: Annotated[str, Param(help="x")]) -> str:
            return x

        fake = CommandResult(cmd=[], stdout="job-1", stderr="", returncode=0)
        with patch("reflow.executors.slurm.run_cmd", return_value=fake):
            with new_store(tmp_path) as st:
                run_id = wf.submit_run(
                    run_dir=tmp_path / "r", store=st, parameters={"x": "v"}
                )
        with new_store(tmp_path) as st:
            inst = st.get_task_instance(run_id, "step", None)
        assert inst is not None

    def test_dispatch_single_row_none_raises(self, tmp_path: Path) -> None:
        """If get_task_instance returns None after insert, RuntimeError is raised."""
        from unittest.mock import patch

        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def step() -> str:
            return "ok"

        with new_store(tmp_path) as st:
            run_id = wf.submit_run(run_dir=tmp_path / "r", store=st, parameters={})
            with patch.object(st, "get_task_instance", return_value=None):
                with pytest.raises(RuntimeError, match="Could not create instance"):
                    from reflow.executors.local import LocalExecutor

                    wf._dispatch_single(
                        run_id,
                        tmp_path,
                        wf.tasks["step"],
                        st,
                        LocalExecutor(),
                    )

    def _singleton_wf(self) -> Workflow:
        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def step(x: Annotated[str, Param(help="X")]) -> str:
            return x

        wf.validate()
        return wf

    def test_singleton_rejection_marks_failed(self, tmp_path: Path) -> None:
        wf = self._singleton_wf()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            st.insert_task_instance("r1", "step", None, TaskState.PENDING, {"x": "v"})
            jid = wf._dispatch_single(
                "r1", tmp_path, wf.tasks["step"], st, _RejectingExecutor()
            )
            assert jid is None
            row = st.get_task_instance("r1", "step", None)
            assert row is not None and row["state"] == "FAILED"

    def test_singleton_rejection_finalises_run_failed(self, tmp_path: Path) -> None:
        wf = self._singleton_wf()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            st.insert_task_instance("r1", "step", None, TaskState.PENDING, {"x": "v"})
            wf._dispatch_single(
                "r1", tmp_path, wf.tasks["step"], st, _RejectingExecutor()
            )
            wf._maybe_finalise_run("r1", st)
            assert st.get_run("r1")["status"] == "FAILED"

    def test_effective_dependencies(self) -> None:
        wf = Workflow("w")

        @wf.job()
        def a() -> str:
            return "ok"

        @wf.job()
        def b() -> str:
            return "ok"

        @wf.job(after=["b"])
        def c(x: Annotated[str, Result(step="a")]) -> str:
            return x

        wf.validate()
        deps = wf._effective_dependencies(wf.tasks["c"])
        assert "a" in deps
        assert "b" in deps


class TestCache:
    """Cache hits, forcing, and verifying cached outputs."""

    def test_cache_hit_skips_submission(self, tmp_path: Path) -> None:
        """A cached result should appear as SUCCESS without PENDING/submission."""
        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job(cache=True)
        def step(x: Annotated[str, Param(help="X")]) -> str:
            return x.upper()

        # First run establishes the cache via local runner.
        with new_store(tmp_path) as st:
            run1 = wf.run_local(run_dir=tmp_path / "r1", store=st, x="hello")
            row1 = st.get_task_instance(run1.run_id, "step", None)
            assert row1["state"] == "SUCCESS"

            # Second run should resolve from cache.
            run2 = wf.run_local(run_dir=tmp_path / "r2", store=st, x="hello")
            row2 = st.get_task_instance(run2.run_id, "step", None)
            assert row2["state"] == "SUCCESS"

    def test_force_bypasses_cache(self, tmp_path: Path) -> None:
        call_count = {"n": 0}

        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job(cache=True)
        def step(x: Annotated[str, Param(help="X")]) -> str:
            call_count["n"] += 1
            return x.upper()

        with new_store(tmp_path) as st:
            wf.run_local(run_dir=tmp_path / "r1", store=st, x="hi")
            assert call_count["n"] == 1
            wf.run_local(run_dir=tmp_path / "r2", store=st, x="hi", force=True)
            assert call_count["n"] == 2

    def test_should_force_global_flag(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def step() -> str:
            return "ok"

        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {"__force__": True})
            assert wf._should_force(st, "r1", "step")

    def test_should_force_task_specific(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def step() -> str:
            return "ok"

        @wf.job()
        def other() -> str:
            return "ok"

        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {"__force_tasks__": ["step"]})
            assert wf._should_force(st, "r1", "step")
            assert not wf._should_force(st, "r1", "other")

    def test_collect_upstream_output_hashes(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def upstream() -> str:
            return "ok"

        @wf.job()
        def downstream(x: Annotated[str, Result(step="upstream")]) -> str:
            return x

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid = st.insert_task_instance("r1", "upstream", None, TaskState.SUCCESS, {})
            st.update_task_success(iid, "ok")
            hashes = wf._collect_upstream_output_hashes(
                st, "r1", wf.tasks["downstream"]
            )
            assert isinstance(hashes, list)

    def test_ingest_results_logs_when_n_gt_zero(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """dispatch() logs an INFO message when worker results are ingested."""
        import logging

        from reflow.results import write_result

        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def step() -> str:
            return "ok"

        with new_store(tmp_path) as st:
            run_id = wf.submit_run(run_dir=tmp_path / "r", store=st, parameters={})
            row = st.get_task_instance(run_id, "step", None)
            iid = int(row["id"])
            write_result(
                run_id=run_id,
                task_name="step",
                array_index=None,
                instance_id=iid,
                state=TaskState.SUCCESS,
                output="ok",
            )
            with caplog.at_level(logging.INFO, logger="reflow.workflow._dispatch"):
                wf.dispatch(run_id, st, tmp_path / "r")
        assert "Ingested" in caplog.text

    def test_try_cache_returns_true_on_cache_hit(self, tmp_path: Path) -> None:
        """_try_cache inserts SUCCESS and returns True on a valid cache hit."""
        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))
        call_count = {"n": 0}

        @wf.job(cache=True)
        def step(x: Annotated[str, Param(help="x")]) -> str:
            call_count["n"] += 1
            return x.upper()

        with new_store(tmp_path) as st:
            wf.run_local(run_dir=tmp_path / "r1", store=st, x="hi")
            assert call_count["n"] == 1
            run2 = wf.run_local(run_dir=tmp_path / "r1", store=st, x="hi")
            assert call_count["n"] == 1
            row = st.get_task_instance(run2.run_id, "step", None)
            assert row["state"] == "SUCCESS"
            assert row["output"] == "HI"


class TestInputs:
    """Resolving a task's inputs from upstream results."""

    def test_direct_wire_mode(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def source() -> str:
            return "value"

        @wf.job()
        def sink(x: Annotated[str, Result(step="source")]) -> str:
            return x

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid = st.insert_task_instance("r1", "source", None, TaskState.SUCCESS, {})
            st.update_task_success(iid, "value")
            resolved = wf._resolve_result_inputs(st, "r1", wf.tasks["sink"])
            assert resolved["x"] == "value"

    def test_fan_out_wire_mode(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def source() -> list[str]:
            return ["a", "b", "c"]

        @wf.array_job()
        def sink(item: Annotated[str, Result(step="source")]) -> str:
            return item

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid = st.insert_task_instance("r1", "source", None, TaskState.SUCCESS, {})
            st.update_task_success(iid, ["a", "b", "c"])
            resolved = wf._resolve_result_inputs(st, "r1", wf.tasks["sink"])
            assert resolved["item"] == ["a", "b", "c"]

    def test_gather_wire_mode(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def upstream() -> list[str]:
            return ["a", "b"]

        @wf.array_job()
        def source(item: Annotated[str, Result(step="upstream")]) -> str:
            return item.upper()

        @wf.job()
        def sink(items: Annotated[list[str], Result(step="source")]) -> str:
            return ",".join(items)

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            for i, val in enumerate(["A", "B"]):
                iid = st.insert_task_instance("r1", "source", i, TaskState.SUCCESS, {})
                st.update_task_success(iid, val)
            resolved = wf._resolve_result_inputs(st, "r1", wf.tasks["sink"])
            assert sorted(resolved["items"]) == ["A", "B"]

    def test_broadcast_wire_mode(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def config_step() -> list[str]:
            return ["cfg1", "cfg2"]

        @wf.array_job()
        def worker(
            cfg: Annotated[list[str], Result(step="config_step", broadcast=True)],
            item: Annotated[str, Param(help="I")],
        ) -> str:
            return item

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {"item": "x"})
            iid = st.insert_task_instance(
                "r1", "config_step", None, TaskState.SUCCESS, {}
            )
            st.update_task_success(iid, ["cfg1", "cfg2"])
            resolved = wf._resolve_result_inputs(st, "r1", wf.tasks["worker"])
            assert resolved["cfg"] == ["cfg1", "cfg2"]

    def test_find_fan_out_param(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def source() -> list[str]:
            return ["a", "b"]

        @wf.array_job()
        def sink(item: Annotated[str, Result(step="source")]) -> str:
            return item

        wf.validate()
        param = wf._find_fan_out_param(wf.tasks["sink"])
        assert param == "item"

    def test_find_fan_out_param_broadcast_skipped(self, tmp_path: Path) -> None:
        """Broadcast params must not be picked as the fan-out dimension."""
        wf = Workflow("wf")

        @wf.job()
        def config_step() -> list[str]:
            return ["cfg"]

        @wf.job()
        def source() -> list[str]:
            return ["a", "b"]

        @wf.array_job()
        def sink(
            cfg: Annotated[list[str], Result(step="config_step", broadcast=True)],
            item: Annotated[str, Result(step="source")],
        ) -> str:
            return item

        wf.validate()
        param = wf._find_fan_out_param(wf.tasks["sink"])
        assert param == "item"

    def test_find_fan_out_param_all_broadcast_returns_none(
        self, tmp_path: Path
    ) -> None:
        """_find_fan_out_param returns None when every dep is broadcast."""
        wf = Workflow("wf")

        @wf.job()
        def cfg() -> list[str]:
            return ["c"]

        @wf.job()
        def source() -> list[str]:
            return ["a", "b"]

        @wf.array_job()
        def process(
            item: Annotated[str, Result(step="source")],
            extra: Annotated[list[str], Result(step="cfg", broadcast=True)],
        ) -> str:
            return item

        wf.validate()
        import copy

        spec = copy.copy(wf.tasks["process"])
        from reflow.params import Result as R

        spec.result_deps = {
            k: R(step=v.steps[0], broadcast=True) for k, v in spec.result_deps.items()
        }
        result = wf._find_fan_out_param(spec)
        assert result is None

    def test_resolve_result_inputs_hints_exception(self, tmp_path: Path) -> None:
        """_resolve_result_inputs returns {} when get_type_hints raises."""
        from unittest.mock import patch

        wf = Workflow("wf")

        @wf.job()
        def source() -> str:
            return "v"

        @wf.job()
        def sink(x: Annotated[str, Result(step="source")]) -> str:
            return x

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid = st.insert_task_instance("r1", "source", None, TaskState.SUCCESS, {})
            st.update_task_success(iid, "v")
            # get_type_hints is imported locally in _local; patch at typing module level
            with patch("typing.get_type_hints", side_effect=Exception("bad")):
                result = wf._resolve_result_inputs(st, "r1", wf.tasks["sink"])
            assert isinstance(result, dict)


class TestArray:
    """Dispatching array tasks."""

    def test_array_dispatch_creates_instances(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def prep(x: Annotated[str, Param(help="X")]) -> list[str]:
            return ["a", "b", "c"]

        @wf.array_job()
        def process(item: Annotated[str, Result(step="prep")]) -> str:
            return item.upper()

        with new_store(tmp_path) as st:
            # First run via local so prep's output lands in the store.
            wf.run_local(run_dir=tmp_path / "r1", store=st, x="val")
            # Second submission via submit_run — dispatch sees prep is done
            # and should create process instances.
            run_id2 = wf.submit_run(
                run_dir=tmp_path / "r2", store=st, parameters={"x": "val"}
            )
            instances = st.list_task_instances(run_id2)
            assert len(instances) >= 1

    def test_array_dispatch_no_result_inputs_returns_none(self, tmp_path: Path) -> None:
        """Array task with no upstream results should not be dispatched."""
        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def source() -> list[str]:
            return ["a", "b"]

        @wf.array_job()
        def process(item: Annotated[str, Result(step="source")]) -> str:
            return item

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            from reflow.executors.local import LocalExecutor

            jid = wf._dispatch_array(
                "r1",
                tmp_path,
                wf.tasks["process"],
                st,
                LocalExecutor(),
            )
            assert jid is None  # source not done yet

    def test_array_dispatch_retrying_instances(self, tmp_path: Path) -> None:
        """RETRYING instances should be re-submitted as a partial array."""
        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def source() -> list[str]:
            return ["a", "b"]

        @wf.array_job()
        def process(item: Annotated[str, Result(step="source")]) -> str:
            return item

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            # Seed source output so deps are satisfied.
            iid_src = st.insert_task_instance(
                "r1", "source", None, TaskState.SUCCESS, {}
            )
            st.update_task_success(iid_src, ["a", "b"])
            # Insert two process instances, one RETRYING.
            iid0 = st.insert_task_instance(
                "r1", "process", 0, TaskState.SUCCESS, {"item": "a"}
            )
            st.update_task_success(iid0, "A")
            st.insert_task_instance(
                "r1", "process", 1, TaskState.RETRYING, {"item": "b"}
            )

            from reflow.executors.local import LocalExecutor

            jid = wf._dispatch_array(
                "r1",
                tmp_path,
                wf.tasks["process"],
                st,
                LocalExecutor(),
            )
            # Local executor always succeeds; just check a job id was returned
            assert jid is not None

    def test_maybe_finalise_cancels_on_pending_active(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def step() -> str:
            return "ok"

        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            st.insert_task_instance("r1", "step", None, TaskState.RUNNING, {})
            wf._maybe_finalise_run("r1", st)
            # Still running, should not be finalised
            assert st.get_run("r1")["status"] == "RUNNING"

    def test_maybe_finalise_cancelled_state(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def step() -> str:
            return "ok"

        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            st.insert_task_instance("r1", "step", None, TaskState.CANCELLED, {})
            wf._maybe_finalise_run("r1", st)
            # Cancelled is not "all ok" and not FAILED, status stays unchanged
            status = st.get_run("r1")["status"]
            assert status in ("RUNNING", "FAILED", "CANCELLED")

    def test_array_parallelism_appended_to_arr_str(self, tmp_path: Path) -> None:
        """array_parallelism config appends %N to the array string."""
        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def source() -> list[str]:
            return ["a", "b", "c"]

        @wf.array_job(array_parallelism=2)
        def process(item: Annotated[str, Result(step="source")]) -> str:
            return item

        with new_store(tmp_path) as st:
            run_id = wf.submit_run(run_dir=tmp_path / "r", store=st, parameters={})
            row = st.get_task_instance(run_id, "source", None)
            st.update_task_success(int(row["id"]), ["a", "b", "c"])
            wf.dispatch(run_id, st, tmp_path / "r")
            # All 3 process instances should have been created
            instances = st.list_task_instances(run_id, task_name="process")
            assert len(instances) == 3

    def test_dispatch_array_broadcast_payload(self, tmp_path: Path) -> None:
        """Broadcast params get the whole value; fan-out param gets per-element."""
        wf = Workflow("wf")

        @wf.job()
        def config_step() -> list[str]:
            return ["cfg"]

        @wf.job()
        def source() -> list[str]:
            return ["a", "b"]

        @wf.array_job()
        def process(
            cfg: Annotated[list[str], Result(step="config_step", broadcast=True)],
            item: Annotated[str, Result(step="source")],
        ) -> str:
            return item

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid_cfg = st.insert_task_instance(
                "r1", "config_step", None, TaskState.SUCCESS, {}
            )
            st.update_task_success(iid_cfg, ["cfg"])
            iid_src = st.insert_task_instance(
                "r1", "source", None, TaskState.SUCCESS, {}
            )
            st.update_task_success(iid_src, ["a", "b"])
            from reflow.executors.local import LocalExecutor

            wf._dispatch_array("r1", tmp_path, wf.tasks["process"], st, LocalExecutor())
            instances = st.list_task_instances("r1", task_name="process")
            assert len(instances) == 2
            # Each element should have broadcast cfg
            for inst in instances:
                assert inst["input"]["cfg"] == ["cfg"]

    def test_array_element_value_list_match_per_element(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def labels() -> list[str]:
            return ["x", "y"]

        @wf.job()
        def items() -> list[str]:
            return ["a", "b"]

        @wf.array_job()
        def process(
            item: Annotated[str, Result(step="items")],
            label: Annotated[str, Result(step="labels")],
        ) -> str:
            return f"{label}:{item}"

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid_l = st.insert_task_instance("r1", "labels", None, TaskState.SUCCESS, {})
            st.update_task_success(iid_l, ["x", "y"])
            iid_i = st.insert_task_instance("r1", "items", None, TaskState.SUCCESS, {})
            st.update_task_success(iid_i, ["a", "b"])
            from reflow.executors.local import LocalExecutor

            wf._dispatch_array("r1", tmp_path, wf.tasks["process"], st, LocalExecutor())
            instances = st.list_task_instances("r1", task_name="process")
            assert len(instances) == 2
            payloads = {i["array_index"]: i["input"] for i in instances}
            assert payloads[0]["item"] == "a"
            assert payloads[1]["item"] == "b"
            assert payloads[0]["label"] == "x"
            assert payloads[1]["label"] == "y"

    def test_array_dispatch_no_fan_param_returns_none(self, tmp_path: Path) -> None:
        """_dispatch_array returns None when _find_fan_out_param is None."""
        from unittest.mock import patch

        wf = Workflow("wf")

        @wf.job()
        def source() -> list[str]:
            return ["a"]

        @wf.array_job()
        def process(item: Annotated[str, Result(step="source")]) -> str:
            return item

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid = st.insert_task_instance("r1", "source", None, TaskState.SUCCESS, {})
            st.update_task_success(iid, ["a"])
            from reflow.executors.local import LocalExecutor

            with patch.object(wf, "_find_fan_out_param", return_value=None):
                result = wf._dispatch_array(
                    "r1", tmp_path, wf.tasks["process"], st, LocalExecutor()
                )
            assert result is None

    def test_array_dispatch_empty_fan_items_returns_none(self, tmp_path: Path) -> None:
        """_dispatch_array returns None when fan_items is empty list."""
        wf = Workflow("wf")

        @wf.job()
        def source() -> list[str]:
            return []

        @wf.array_job()
        def process(item: Annotated[str, Result(step="source")]) -> str:
            return item

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid = st.insert_task_instance("r1", "source", None, TaskState.SUCCESS, {})
            st.update_task_success(iid, [])
            from reflow.executors.local import LocalExecutor

            result = wf._dispatch_array(
                "r1", tmp_path, wf.tasks["process"], st, LocalExecutor()
            )
            assert result is None

    def test_array_dispatch_fan_items_not_list_wraps(self, tmp_path: Path) -> None:
        """A scalar fan_items value is wrapped to a list before dispatch."""
        wf = Workflow("wf")

        @wf.job()
        def source() -> list[str]:
            return ["a"]

        @wf.array_job()
        def process(item: Annotated[str, Result(step="source")]) -> str:
            return item

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid = st.insert_task_instance("r1", "source", None, TaskState.SUCCESS, {})
            st.update_task_success(iid, "single_scalar")
            from reflow.executors.local import LocalExecutor

            wf._dispatch_array("r1", tmp_path, wf.tasks["process"], st, LocalExecutor())
            instances = st.list_task_instances("r1", task_name="process")
            assert len(instances) == 1

    def _seed_source_done(self, st: SqliteStore) -> None:
        st.insert_run("r1", "wf", "u", {})
        iid = st.insert_task_instance("r1", "source", None, TaskState.SUCCESS, {})
        st.update_task_success(iid, ["a", "b", "c"])

    def test_rejection_marks_created_instances_failed(self, tmp_path: Path) -> None:
        wf = _array_wf()
        with new_store(tmp_path) as st:
            self._seed_source_done(st)
            jid = wf._dispatch_array(
                "r1", tmp_path, wf.tasks["process"], st, _RejectingExecutor()
            )
            assert jid is None
            states = task_states(st, "r1", "process")
            assert states  # instances were created
            assert all(s == "FAILED" for s in states.values())

    def test_rejection_records_error_text(self, tmp_path: Path) -> None:
        wf = _array_wf()
        with new_store(tmp_path) as st:
            self._seed_source_done(st)
            wf._dispatch_array(
                "r1", tmp_path, wf.tasks["process"], st, _RejectingExecutor()
            )
            rows = st.list_task_instances("r1", task_name="process")
            assert any("submit limit" in (r.get("error_text") or "") for r in rows)

    def test_rejection_finalises_run_failed(self, tmp_path: Path) -> None:
        wf = _array_wf()
        with new_store(tmp_path) as st:
            self._seed_source_done(st)
            wf._dispatch_array(
                "r1", tmp_path, wf.tasks["process"], st, _RejectingExecutor()
            )
            wf._maybe_finalise_run("r1", st)
            assert st.get_run("r1")["status"] == "FAILED"

    def test_success_path_returns_job_id(self, tmp_path: Path) -> None:
        wf = _array_wf()
        with new_store(tmp_path) as st:
            self._seed_source_done(st)
            jid = wf._dispatch_array(
                "r1", tmp_path, wf.tasks["process"], st, LocalExecutor()
            )
            assert jid is not None
            # nothing left FAILED on the happy path
            assert "FAILED" not in set(task_states(st, "r1", "process").values())

    def test_retrying_array_rejection_marks_failed(self, tmp_path: Path) -> None:
        wf = _array_wf()
        with new_store(tmp_path) as st:
            self._seed_source_done(st)
            # one already-done index and one queued for retry
            iid0 = st.insert_task_instance(
                "r1", "process", 0, TaskState.SUCCESS, {"item": "a"}
            )
            st.update_task_success(iid0, "a")
            st.insert_task_instance(
                "r1", "process", 1, TaskState.RETRYING, {"item": "b"}
            )
            jid = wf._dispatch_array(
                "r1", tmp_path, wf.tasks["process"], st, _RejectingExecutor()
            )
            assert jid is None
            states = task_states(st, "r1", "process")
            assert states[1] == "FAILED"  # the retrying one failed to submit
            assert states[0] == "SUCCESS"  # the done one is untouched


class TestChain:
    """Chained wiring."""

    def test_chain_wire_mode_dispatch(self, tmp_path: Path) -> None:
        """CHAIN wire mode: array→array, upstream outputs passed as list."""
        wf = Workflow("wf")

        @wf.job()
        def source() -> list[str]:
            return ["a", "b"]

        @wf.array_job()
        def stage1(item: Annotated[str, Result(step="source")]) -> str:
            return item.upper()

        @wf.array_job()
        def stage2(item: Annotated[str, Result(step="stage1")]) -> str:
            return item + "!"

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            for i, val in enumerate(["A", "B"]):
                iid = st.insert_task_instance("r1", "stage1", i, TaskState.SUCCESS, {})
                st.update_task_success(iid, val)
            resolved = wf._resolve_result_inputs(st, "r1", wf.tasks["stage2"])
            # CHAIN: list of upstream array outputs
            assert resolved["item"] == ["A", "B"]


class TestWaves:
    """Arrays submitted in waves under max_submit_jobs."""

    def test_first_wave_respects_cap(self, tmp_path: Path) -> None:
        wf, _ = _wf(cap=2, n_items=5)
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid = st.insert_task_instance("r1", "source", None, TaskState.SUCCESS, {})
            st.update_task_success(iid, [f"x{i}" for i in range(5)])
            ex = _RecordingExecutor()

            jid = wf._dispatch_array("r1", tmp_path, wf.tasks["process"], st, ex)

            assert jid == "job1"
            # all 5 instances created; only 2 submitted this wave, 3 still pending
            assert _state_counts(st) == {"SUBMITTED": 2, "PENDING": 3}
            # array string is the capped, parallelism-tagged range
            assert ex.arrays == ["0-1%4"]

    def test_waves_drain_until_empty(self, tmp_path: Path) -> None:
        wf, _ = _wf(cap=2, n_items=5)
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid = st.insert_task_instance("r1", "source", None, TaskState.SUCCESS, {})
            st.update_task_success(iid, [f"x{i}" for i in range(5)])
            ex = _RecordingExecutor()
            spec = wf.tasks["process"]

            # wave 1: indices 0,1
            wf._dispatch_array("r1", tmp_path, spec, st, ex)
            _complete(st, [0, 1])
            # wave 2: indices 2,3
            wf._dispatch_array("r1", tmp_path, spec, st, ex)
            _complete(st, [2, 3])
            # wave 3: index 4 (single)
            wf._dispatch_array("r1", tmp_path, spec, st, ex)
            _complete(st, [4])
            # nothing left to submit
            jid_final = wf._dispatch_array("r1", tmp_path, spec, st, ex)

            assert ex.arrays == ["0-1%4", "2-3%4", "4%4"]
            assert jid_final is None
            assert _state_counts(st) == {"SUCCESS": 5}

    def test_no_cap_submits_whole_array_at_once(self, tmp_path: Path) -> None:
        wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def source() -> list[str]:
            return [f"x{i}" for i in range(5)]

        @wf.array_job(array_parallelism=4)
        def process(item: Annotated[str, Result(step="source")]) -> str:
            return item

        wf.validate()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid = st.insert_task_instance("r1", "source", None, TaskState.SUCCESS, {})
            st.update_task_success(iid, [f"x{i}" for i in range(5)])
            ex = _RecordingExecutor()
            wf._dispatch_array("r1", tmp_path, wf.tasks["process"], st, ex)
            # cap unset -> single submission of the full range
            assert ex.arrays == ["0-4%4"]
            assert _state_counts(st) == {"SUBMITTED": 5}

    def test_wave_uses_local_executor_for_real(self, tmp_path: Path) -> None:
        # sanity: the capped path also works with a real executor (LocalExecutor)
        wf, _ = _wf(cap=3, n_items=4)
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid = st.insert_task_instance("r1", "source", None, TaskState.SUCCESS, {})
            st.update_task_success(iid, [f"x{i}" for i in range(4)])
            jid = wf._dispatch_array(
                "r1", tmp_path, wf.tasks["process"], st, LocalExecutor()
            )
            assert jid is not None
            # 3 submitted (the cap), 1 still pending for the next wave
            counts = _state_counts(st)
            assert counts.get("PENDING", 0) == 1


class TestFinalise:
    """When a run is over, and how it ended."""

    @staticmethod
    def _build_wf() -> Workflow:
        wf = Workflow("d", config=Config({"executor": {"mode": "dry-run"}}))

        @wf.job()
        def prep(x: Annotated[str, Param(help="X")]) -> list[str]:
            return ["a", "b"]

        @wf.array_job()
        def conv(item: Annotated[str, Result(step="prep")]) -> str:
            return item.upper()

        return wf

    def test_dispatch_singleton_and_array(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Submit + dispatch cycle via dry-run executor."""
        monkeypatch.setenv("REFLOW_MODE", "dry-run")
        wf = self._build_wf()
        st = new_store(tmp_path)
        run = wf.submit(
            run_dir=tmp_path / "r",
            x="val",
            store=st,
        )
        # Verify task instances were created
        instances = st.list_task_instances(run.run_id)
        assert len(instances) >= 1
        assert run.run_id.startswith("d-")

    def test_maybe_finalise_all_success(self, tmp_path: Path) -> None:
        """_maybe_finalise_run marks run as SUCCESS when all tasks done."""
        wf = Workflow("f")

        @wf.job()
        def a() -> str:
            return "ok"

        st = new_store(tmp_path)
        run_id = "test-final-ok"
        st.insert_run(run_id, "f", "u", {})
        st.insert_task_instance(run_id, "a", None, TaskState.SUCCESS, {})

        wf._maybe_finalise_run(run_id, st)
        run = st.get_run(run_id)
        assert run["status"] == "SUCCESS"

    def test_maybe_finalise_with_failure(self, tmp_path: Path) -> None:
        wf = Workflow("f")

        @wf.job()
        def a() -> str:
            return "ok"

        @wf.job()
        def b() -> str:
            return "ok"

        st = new_store(tmp_path)
        run_id = "test-final-fail"
        st.insert_run(run_id, "f", "u", {})
        st.insert_task_instance(run_id, "a", None, TaskState.SUCCESS, {})
        st.insert_task_instance(run_id, "b", None, TaskState.FAILED, {})

        wf._maybe_finalise_run(run_id, st)
        assert st.get_run(run_id)["status"] == "FAILED"

    def test_maybe_finalise_active_noop(self, tmp_path: Path) -> None:
        wf = Workflow("f")

        @wf.job()
        def a() -> str:
            return "ok"

        st = new_store(tmp_path)
        run_id = "test-final-active"
        st.insert_run(run_id, "f", "u", {})
        st.insert_task_instance(run_id, "a", None, TaskState.RUNNING, {})

        wf._maybe_finalise_run(run_id, st)
        assert st.get_run(run_id)["status"] == "RUNNING"


class TestWorker:
    """The worker that runs one task instance."""

    def _setup(self, tmp_path: Path) -> tuple[Workflow, SqliteStore, str]:
        wf = Workflow("w")

        @wf.job()
        def task_ok(val: Annotated[str, Param(help="V")]) -> str:
            return val.upper()

        @wf.job()
        def task_fail(val: Annotated[str, Param(help="V")]) -> str:
            raise RuntimeError("worker boom")

        st = new_store(tmp_path)
        run_id = "w-test-001"
        st.insert_run(run_id, "w", "u", {"val": "hello", "run_dir": str(tmp_path)})
        return wf, st, run_id

    def test_worker_success(self, tmp_path: Path) -> None:
        wf, st, run_id = self._setup(tmp_path)
        st.insert_task_instance(
            run_id,
            "task_ok",
            None,
            TaskState.PENDING,
            {},
        )
        st.update_task_submitted(run_id, "task_ok", "j1")

        wf.worker(run_id, st, tmp_path, "task_ok")

        # Result file should have been written and can be ingested

        n = ingest_results(run_id, st)
        assert n == 1
        row = st.get_task_instance(run_id, "task_ok", None)
        assert row["state"] == "SUCCESS"

    def test_worker_failure(self, tmp_path: Path) -> None:
        wf, st, run_id = self._setup(tmp_path)
        st.insert_task_instance(
            run_id,
            "task_fail",
            None,
            TaskState.PENDING,
            {},
        )
        st.update_task_submitted(run_id, "task_fail", "j2")

        with pytest.raises(RuntimeError, match="worker boom"):
            wf.worker(run_id, st, tmp_path, "task_fail")

        n = ingest_results(run_id, st)
        assert n == 1
        row = st.get_task_instance(run_id, "task_fail", None)
        assert row["state"] == "FAILED"

    def test_worker_unknown_task(self, tmp_path: Path) -> None:
        wf, st, run_id = self._setup(tmp_path)
        with pytest.raises(KeyError, match="Unknown task"):
            wf.worker(run_id, st, tmp_path, "nonexistent")

    def test_worker_missing_instance(self, tmp_path: Path) -> None:
        wf, st, run_id = self._setup(tmp_path)
        # No instance was inserted for task_ok
        with pytest.raises(KeyError, match="Instance not found"):
            wf.worker(run_id, st, tmp_path, "task_ok")

    def test_worker_continues_if_update_running_fails(self, tmp_path: Path) -> None:
        """update_task_running exception is swallowed; task still executes."""
        wf = Workflow("w")

        @wf.job()
        def task(val: Annotated[str, Param(help="V")]) -> str:
            return val.upper()

        st = new_store(tmp_path)
        run_id = "w-upd-001"
        st.insert_run(run_id, "w", "u", {"val": "hi", "run_dir": str(tmp_path)})
        st.insert_task_instance(run_id, "task", None, TaskState.PENDING, {})
        st.update_task_submitted(run_id, "task", "j1")

        with patch.object(
            st, "update_task_running", side_effect=Exception("db locked")
        ):
            wf.worker(run_id, st, tmp_path, "task")

        from reflow.results import ingest_results

        ingest_results(run_id, st)
        row = st.get_task_instance(run_id, "task", None)
        assert row["state"] == "SUCCESS"


# --- the cache, through dispatch -----------------------------------------------


def cached_pipeline(
    tmp_path: Path, verify: Any = None
) -> tuple[Workflow, SqliteStore, str]:
    """A pipeline whose first run filled the cache, and a second run ready to dispatch.

    The second run's first task is done, with the same output (and hash)
    as in the first run: dispatching it again finds every element cached.
    """
    wf = Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))

    @wf.job(cache=True)
    def prep(x: Annotated[str, Param(help="X")]) -> list[str]:
        return ["a", "b"]

    options = {"verify": verify} if verify else {}

    @wf.array_job(cache=True, **options)
    def convert(item: Annotated[str, Result(step="prep")]) -> str:
        return item.upper()

    st = new_store(tmp_path)
    wf.run_local(run_dir=tmp_path / "r1", store=st, x="v")
    run_id = wf.submit_run(run_dir=tmp_path / "r2", store=st, parameters={"x": "v"})
    row = st.get_task_instance(run_id, "prep", None)
    st.update_task_success(int(row["id"]), ["a", "b"], compute_output_hash(["a", "b"]))
    return wf, st, run_id


class TestCacheThroughDispatch:
    """A second run finds its array elements in the cache and submits nothing."""

    def test_cached_elements_are_not_submitted(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        wf, st, run_id = cached_pipeline(tmp_path)
        with caplog.at_level("INFO"):
            wf.dispatch(run_id, st, tmp_path / "r2")
        assert task_states(st, run_id, "convert") == {0: "SUCCESS", 1: "SUCCESS"}
        assert st.get_run(run_id)["status"] == "SUCCESS"
        assert "All 2 instances of convert resolved from cache" in caplog.text

    def test_a_stale_cache_is_submitted_again(self, tmp_path: Path) -> None:
        checked: list[Any] = []

        def stale(output: Any) -> bool:
            checked.append(output)
            return False

        wf, st, run_id = cached_pipeline(tmp_path, verify=stale)
        wf.dispatch(run_id, st, tmp_path / "r2", verify=True)
        assert sorted(checked) == ["A", "B"]
        assert task_states(st, run_id, "convert") == {0: "SUBMITTED", 1: "SUBMITTED"}

    def test_a_missing_output_hash_is_computed(self, tmp_path: Path) -> None:
        wf, st, run_id = cached_pipeline(tmp_path)
        st.conn.execute(
            "UPDATE task_instances SET output_hash = '' WHERE task_name = 'convert'"
        )
        st.conn.commit()
        wf.dispatch(run_id, st, tmp_path / "r2")
        rows = st.list_task_instances(run_id, task_name="convert")
        assert [row["output_hash"] for row in rows] == [
            compute_output_hash("A"),
            compute_output_hash("B"),
        ]

    def test_try_cache_declines_uncached_and_forced_tasks(self, tmp_path: Path) -> None:
        wf, st, run_id = cached_pipeline(tmp_path)
        convert = wf.tasks["convert"]
        hashes = wf._collect_upstream_output_hashes(st, run_id, convert)
        args = (st, run_id, convert, {"item": "a"}, 0, hashes)
        assert wf._try_cache(*args)  # parameters read from the store
        convert.config.cache = False
        assert not wf._try_cache(*args)
        convert.config.cache = True
        st.conn.execute(
            "UPDATE runs SET parameters = ? WHERE run_id = ?",
            ('{"x": "v", "__force_tasks__": ["convert"]}', run_id),
        )
        st.conn.commit()
        assert not wf._try_cache(*args)


# --- inputs, when types don't settle the wiring -----------------------------------


@pytest.mark.parametrize(
    ("indices", "written"),
    [([], ""), ([3], "3"), ([0, 1, 2, 5, 7, 8], "0-2,5,7-8"), ([1, 3], "1,3")],
)
def test_array_indices_in_slurm_syntax(indices: list[int], written: str) -> None:
    assert _compress_indices(indices) == written


class TestUntypedInputs:
    """Without usable type hints, inputs pass as they are and fan out on the first."""

    def test_an_upstream_without_a_return_type(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def source():  # type: ignore[no-untyped-def]
            return "scalar"

        @wf.array_job()
        def process(item: Annotated[str, Result(step="source")]) -> str:
            return item

        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            iid = st.insert_task_instance("r1", "source", None, TaskState.SUCCESS, {})
            st.update_task_success(iid, "scalar")
            spec = wf.tasks["process"]
            assert wf._resolve_result_inputs(st, "r1", spec) == {"item": "scalar"}
            assert wf._find_fan_out_param(spec) == "item"  # the first, by default
            wf._dispatch_array("r1", tmp_path, spec, st, LocalExecutor())
            assert task_states(st, "r1", "process") == {0: "SUBMITTED"}

    def test_hints_that_cant_be_read(self, tmp_path: Path) -> None:
        wf = _array_wf()
        spec = wf.tasks[next(name for name, s in wf.tasks.items() if s.result_deps)]
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            with patch(
                "reflow.workflow._dispatch.get_type_hints", side_effect=NameError("x")
            ):
                assert wf._find_fan_out_param(spec) is None
                resolved = wf._resolve_result_inputs(st, "r1", spec)
            assert set(resolved) == set(spec.result_deps)

    def test_hints_without_the_parameter(self) -> None:
        wf = _array_wf()
        spec = wf.tasks[next(name for name, s in wf.tasks.items() if s.result_deps)]
        with patch("reflow.workflow._dispatch.get_type_hints", return_value={}):
            assert wf._find_fan_out_param(spec) == next(iter(spec.result_deps))

    def test_types_that_dont_fit_fall_back_to_the_first(self) -> None:
        wf = Workflow("wf")

        @wf.job()
        def source() -> int:
            return 1

        @wf.array_job()
        def process(item: Annotated[str, Result(step="source")]) -> str:
            return item

        assert wf._find_fan_out_param(wf.tasks["process"]) == "item"

    def test_a_singleton_without_output(self, tmp_path: Path) -> None:
        wf = Workflow("wf")

        @wf.job()
        def up() -> str:
            return "x"

        @wf.job()
        def down(x: Annotated[str, Result(step="up")]) -> str:
            return x

        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            st.insert_task_instance("r1", "up", None, TaskState.SUCCESS, {})
            assert wf._resolve_result_inputs(st, "r1", wf.tasks["down"]) == {"x": None}


class TestNothingToDo:
    def test_an_empty_wave_submits_nothing(self, tmp_path: Path) -> None:
        wf = _array_wf()
        spec = next(s for s in wf.tasks.values() if s.config.array)
        with new_store(tmp_path) as st:
            assert (
                wf._submit_wave("r1", tmp_path, spec, st, LocalExecutor(), []) is None
            )

    def test_an_array_without_inputs_yet(self, tmp_path: Path) -> None:
        wf = _array_wf()
        spec = next(s for s in wf.tasks.values() if s.config.array)
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            with patch.object(Workflow, "_all_deps_satisfied", return_value=True):
                assert (
                    wf._dispatch_array("r1", tmp_path, spec, st, LocalExecutor())
                    is None
                )

    def test_a_run_without_tasks_is_not_finalised(self, tmp_path: Path) -> None:
        wf = _array_wf()
        with new_store(tmp_path) as st:
            st.insert_run("r1", "wf", "u", {})
            wf._maybe_finalise_run("r1", st)
            assert st.get_run("r1")["status"] == "RUNNING"
