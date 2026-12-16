"""The cache: identities, verification, and parameters in the identity."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated
from unittest.mock import patch

from reflow import (
    Config,
    Param,
    Result,
    RunDir,
    TaskState,
    Workflow,
)
from reflow.cache import (
    compute_identity,
    compute_input_hash,
    compute_output_hash,
    verify_cached_output,
)
from reflow.stores.sqlite import SqliteStore
from reflow.workflow._helpers import build_kwargs, parameter_inputs

from ..helpers import new_store


def _wf() -> Workflow:
    return Workflow("wf", config=Config({"executor": {"mode": "dry-run"}}))


class TestHashing:
    """Input hashes and identities."""

    def test_input_hash_deterministic(self) -> None:
        h1 = compute_input_hash("t", "1", {"x": "a"})
        h2 = compute_input_hash("t", "1", {"x": "a"})
        assert h1 == h2

    def test_input_hash_version_matters(self) -> None:
        h1 = compute_input_hash("t", "1", {"x": "a"})
        h2 = compute_input_hash("t", "2", {"x": "a"})
        assert h1 != h2

    def test_input_hash_inputs_matter(self) -> None:
        h1 = compute_input_hash("t", "1", {"x": "a"})
        h2 = compute_input_hash("t", "1", {"x": "b"})
        assert h1 != h2

    def test_identity_includes_upstream(self) -> None:
        ih = compute_input_hash("t", "1", {})
        id1 = compute_identity(ih, ["upstream_hash_a"])
        id2 = compute_identity(ih, ["upstream_hash_b"])
        assert id1 != id2

    def test_identity_deterministic(self) -> None:
        ih = compute_input_hash("t", "1", {})
        id1 = compute_identity(ih, ["a", "b"])
        id2 = compute_identity(ih, ["a", "b"])
        assert id1 == id2

    def test_output_hash(self) -> None:
        h1 = compute_output_hash(["a.nc", "b.nc"])
        h2 = compute_output_hash(["a.nc", "b.nc"])
        h3 = compute_output_hash(["a.nc", "c.nc"])
        assert h1 == h2
        assert h1 != h3

    def test_tasks_without_params_keep_their_identity(self) -> None:
        """Existing caches of parameter-less tasks stay valid after upgrading."""
        legacy = compute_input_hash("t", "1", {"x": 1})
        assert compute_input_hash("t", "1", {"x": 1}, {}) == legacy
        assert compute_input_hash("t", "1", {"x": 1}, None) == legacy
        assert compute_input_hash("t", "1", {"x": 1}, {"p": 2}) != legacy

    def test_parameter_inputs_excludes_results_and_run_dir(self) -> None:
        wf = _wf()

        @wf.job()
        def src() -> int:
            return 1

        @wf.job()
        def step(
            run_dir: RunDir,
            up: Annotated[int, Result(step="src")],
            a: Annotated[int, Param(help="a")],
            b: Annotated[int, Param(help="b")] = 3,
        ) -> int:
            return up + a + b

        run_params = {"run_dir": "/x", "a": 1, "b": 2, "unrelated": 9}
        params = parameter_inputs(wf.tasks["step"], run_params, {"up": 5})
        assert params == {"a": 1, "b": 2}

    def test_task_local_params_override_globals(self) -> None:
        wf = _wf()

        @wf.job()
        def step(a: Annotated[int, Param(help="a")]) -> int:
            return a

        run_params = {"a": 1, "__task_params__": {"step": {"a": 7}}}
        assert parameter_inputs(wf.tasks["step"], run_params, {}) == {"a": 7}


class TestVerify:
    """Whether a cached output is still there."""

    def test_path_exists(self, tmp_path: Path) -> None:
        f = tmp_path / "test.nc"
        f.touch()
        assert verify_cached_output(str(f), Path, None) is True

    def test_path_missing(self, tmp_path: Path) -> None:
        missing = tmp_path / "missing.nc"
        assert verify_cached_output(str(missing), Path, None) is False

    def test_list_path(self, tmp_path: Path) -> None:
        f1 = tmp_path / "a.nc"
        f2 = tmp_path / "b.nc"
        f1.touch()
        f2.touch()
        assert verify_cached_output([str(f1), str(f2)], list[Path], None) is True

    def test_list_path_one_missing(self, tmp_path: Path) -> None:
        f1 = tmp_path / "a.nc"
        f1.touch()
        assert (
            verify_cached_output(
                [str(f1), str(tmp_path / "missing.nc")], list[Path], None
            )
            is False
        )

    def test_non_path_trusts_cache(self) -> None:
        assert verify_cached_output(42, int, None) is True
        assert verify_cached_output("done", str, None) is True

    def test_custom_callable(self) -> None:
        assert verify_cached_output(42, int, lambda x: x > 0) is True
        assert verify_cached_output(-1, int, lambda x: x > 0) is False

    def test_verify_path_with_bad_value(self) -> None:
        """Non-path-convertible value with Path return type trusts cache."""
        assert verify_cached_output(None, Path, None) is True

    def test_verify_list_path_with_bad_value(self) -> None:
        assert verify_cached_output(None, list[Path], None) is True

    def test_verify_non_path_type(self) -> None:
        assert verify_cached_output({"key": "val"}, dict, None) is True

    def test_output_hash_deterministic_with_default_str(self) -> None:
        """compute_output_hash uses default=str for non-serializable."""
        h = compute_output_hash(Path("/a/b"))
        assert len(h) == 16


class TestStore:
    """Finding cached results in the store, across runs."""

    def test_find_cached(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})

        ih = compute_input_hash("t", "1", {"x": "a"})
        identity = compute_identity(ih, [])
        iid = store.insert_task_instance(
            "r1",
            "t",
            None,
            TaskState.PENDING,
            {},
            identity=identity,
            input_hash=ih,
        )
        store.update_task_running(iid)
        oh = compute_output_hash("result")
        store.update_task_success(iid, "result", output_hash=oh)

        cached = store.find_cached("t", identity)
        assert cached is not None
        assert cached["output"] == "result"
        assert cached["output_hash"] == oh

    def test_find_cached_miss(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        assert store.find_cached("t", "nonexistent") is None

    def test_cross_run_cache(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})

        ih = compute_input_hash("t", "1", {"x": "a"})
        identity = compute_identity(ih, [])
        iid = store.insert_task_instance(
            "r1",
            "t",
            None,
            TaskState.PENDING,
            {},
            identity=identity,
            input_hash=ih,
        )
        store.update_task_running(iid)
        store.update_task_success(iid, "result", output_hash="oh1")

        # New run, same identity should still find it
        store.insert_run("r2", "g", "u", {})
        cached = store.find_cached("t", identity)
        assert cached is not None

    def test_version_bump_invalidates(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})

        ih_v1 = compute_input_hash("t", "1", {"x": "a"})
        id_v1 = compute_identity(ih_v1, [])
        iid = store.insert_task_instance(
            "r1",
            "t",
            None,
            TaskState.PENDING,
            {},
            identity=id_v1,
            input_hash=ih_v1,
        )
        store.update_task_running(iid)
        store.update_task_success(iid, "result_v1", output_hash="oh1")

        # Version 2: different identity, cache miss
        ih_v2 = compute_input_hash("t", "2", {"x": "a"})
        id_v2 = compute_identity(ih_v2, [])
        assert store.find_cached("t", id_v2) is None

    def test_upstream_change_propagates(self, tmp_path: Path) -> None:
        store = SqliteStore.for_run_dir(tmp_path)
        store.init()
        store.insert_run("r1", "g", "u", {})

        ih = compute_input_hash("downstream", "1", {"x": "a"})
        id_old = compute_identity(ih, ["upstream_hash_old"])
        iid = store.insert_task_instance(
            "r1",
            "downstream",
            None,
            TaskState.PENDING,
            {},
            identity=id_old,
            input_hash=ih,
        )
        store.update_task_running(iid)
        store.update_task_success(iid, "old_result", output_hash="oh_old")

        # Same inputs but different upstream hash: cache miss
        id_new = compute_identity(ih, ["upstream_hash_new"])
        assert store.find_cached("downstream", id_new) is None


class TestParameters:
    """A changed parameter value runs the task again."""

    def test_changed_param_reruns_singleton(self, tmp_path: Path) -> None:
        wf = _wf()
        calls: list[str] = []

        @wf.job()
        def echo(value: Annotated[str, Param(help="v")]) -> str:
            calls.append(value)
            return value

        with new_store(tmp_path) as st:
            outputs = []
            for i, value in enumerate(["first", "second", "first"]):
                run = wf.run_local(run_dir=tmp_path / f"r{i}", store=st, value=value)
                outputs.append(st.get_singleton_output(run.run_id, "echo"))
        assert outputs == ["first", "second", "first"]
        assert calls == ["first", "second"], "the third run is a genuine cache hit"

    def test_changed_param_reruns_array_elements(self, tmp_path: Path) -> None:
        wf = _wf()
        calls: list[str] = []

        @wf.job()
        def items() -> list[str]:
            return ["a", "b"]

        @wf.array_job()
        def tag(
            item: Annotated[str, Result(step="items")],
            suffix: Annotated[str, Param(help="s")],
        ) -> str:
            calls.append(item + suffix)
            return item + suffix

        with new_store(tmp_path) as st:
            run1 = wf.run_local(run_dir=tmp_path / "r1", store=st, suffix="1")
            run2 = wf.run_local(run_dir=tmp_path / "r2", store=st, suffix="2")
            assert st.get_array_outputs(run1.run_id, "tag") == ["a1", "b1"]
            assert st.get_array_outputs(run2.run_id, "tag") == ["a2", "b2"]
        assert calls == ["a1", "b1", "a2", "b2"]

    def test_params_a_task_does_not_take_keep_the_cache(self, tmp_path: Path) -> None:
        """Only the parameters in a task's signature belong to its identity."""
        wf = _wf()
        calls = {"stable": 0, "volatile": 0}

        @wf.job()
        def stable(base: Annotated[str, Param(help="b")]) -> str:
            calls["stable"] += 1
            return base

        @wf.job()
        def volatile(
            upstream: Annotated[str, Result(step="stable")],
            label: Annotated[str, Param(help="l")],
        ) -> str:
            calls["volatile"] += 1
            return upstream + label

        with new_store(tmp_path) as st:
            wf.run_local(run_dir=tmp_path / "r1", store=st, base="x", label="1")
            wf.run_local(run_dir=tmp_path / "r2", store=st, base="x", label="2")
        assert calls == {"stable": 1, "volatile": 2}

    def test_run_dir_is_not_part_of_the_identity(self, tmp_path: Path) -> None:
        wf = _wf()
        calls = {"n": 0}

        @wf.job()
        def step(run_dir: RunDir, x: Annotated[int, Param(help="x")]) -> int:
            calls["n"] += 1
            return x

        with new_store(tmp_path) as st:
            wf.run_local(run_dir=tmp_path / "r1", store=st, x=1)
            wf.run_local(run_dir=tmp_path / "r2", store=st, x=1)
        assert calls["n"] == 1

    def test_dispatch_respects_param_values(self, tmp_path: Path) -> None:
        """The scheduler path uses the same identity as the local runner.

        Root tasks are pre-created by ``submit_run`` and always run on the
        scheduler path, so the cached task here sits below a root.
        """
        wf = _wf()

        @wf.job()
        def src() -> int:
            return 1

        @wf.job()
        def echo(
            up: Annotated[int, Result(step="src")],
            value: Annotated[str, Param(help="v")],
        ) -> str:
            return f"{value}{up}"

        def submit(value: str) -> str:
            run_id = wf.submit_run(
                run_dir=tmp_path / value, store=st, parameters={"value": value}
            )
            row = st.get_task_instance(run_id, "src", None)
            st.update_task_success(
                int(row["id"]), 1, output_hash=compute_output_hash(1)
            )
            wf.dispatch(run_id, st, tmp_path / value)
            return run_id

        with new_store(tmp_path) as st:
            wf.run_local(run_dir=tmp_path / "local", store=st, value="first")

            other = submit("second")
            row = st.get_task_instance(other, "echo", None)
            assert row["state"] != "SUCCESS", "a different value must not hit the cache"

            same = submit("first")
            assert st.get_singleton_output(same, "echo") == "first1"


class TestUnreadableHints:
    """Without readable type hints, every parameter counts, and none is a RunDir."""

    def test_identity_and_kwargs_still_come_out(self) -> None:
        wf = Workflow("wf")

        @wf.job()
        def task(x: Annotated[str, Param(help="X")], run_dir: RunDir = RunDir()) -> str:
            return x

        spec = wf.tasks["task"]
        with patch(
            "reflow.workflow._helpers.get_type_hints", side_effect=NameError("x")
        ):
            assert parameter_inputs(spec, {"x": "v"}, {})["x"] == "v"
            assert build_kwargs(spec, {"x": "v", "run_dir": "/r"}, {})["x"] == "v"
