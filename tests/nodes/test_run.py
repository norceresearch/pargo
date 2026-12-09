from json import dumps, loads
from os import environ

import pytest

from pargo import TaskContext, before_task
from pargo import hooks as pargo_hooks
from pargo import utils as utils
from pargo.nodes.run import (
    merge_foreach,
    run_foreach,
    run_step,
    run_when,
)


def test_run_step(tmp_path):
    """Test that run_step produces the expected output."""
    (tmp_path / ".pargo" / "data.json").write_text(dumps({"x": 3}))
    environ["PARGO_DATA"] = dumps({"x": 3})

    result = run_step("double", utils.__name__)
    assert "x" in result and result["x"] == 6


@pytest.mark.parametrize("task", ["choice", "get_items"])
def test_run_step_task_with_invalid_return_type(tmp_path, task):
    """run_step should return None or dict[str, Any]. Test that it fails for invalid return types (bool, list)."""
    (tmp_path / ".pargo" / "data.json").write_text(dumps({"x": 3}))
    environ["PARGO_DATA"] = dumps({"x": 3})

    with pytest.raises(ValueError):
        run_step(task, utils.__name__)


def test_run_when(tmp_path):
    """Test that run_when produces boolean output."""
    data = {"x": 3}
    (tmp_path / ".pargo" / "data.json").write_text(dumps(data))
    environ["PARGO_DATA"] = dumps(data)
    res = run_when("choice", utils.__name__)
    assert isinstance(res, bool)
    assert (tmp_path / ".pargo" / "when.json").exists()


@pytest.mark.parametrize("task", ["double", "triple", "get_items"])
def test_run_when_task_with_invalid_return_type(tmp_path, task):
    """run_when should return a boolean. Test that it fails for invalid return types (dict, dict, list)."""
    (tmp_path / ".pargo" / "data.json").write_text(dumps({"x": 3}))
    environ["PARGO_DATA"] = dumps({"x": 3})

    with pytest.raises(ValueError):
        run_when(task, utils.__name__)


def test_run_foreach(tmp_path):
    """Test that run_foreach produces the expected output."""
    environ["PARGO_DATA"] = dumps({})
    res = run_foreach("get_items", utils.__name__)
    assert isinstance(res, list)
    assert (tmp_path / ".pargo" / "foreach.json").exists()


def test_merge_foreach(tmp_path):
    """Test that merge_foreach correctly merges data."""
    data = [{"x": 1, "y": 2}, {"x": 1, "y": 3}]
    environ["PARGO_DATA"] = dumps(data)
    merge_foreach()
    merged = loads((tmp_path / ".pargo" / "data.json").read_text())
    assert merged["x"] == 1
    assert isinstance(merged["y"], list)
    assert sorted(merged["y"]) == [2, 3]


@pytest.mark.parametrize("task", ["double", "triple", "choice"])
def test_run_foreach_task_with_invalid_return_type(tmp_path, task):
    """run_foreach should return a list. Test that it fails for invalid return types (dict, dict, bool)."""
    (tmp_path / ".pargo" / "data.json").write_text(dumps({"x": 3}))
    environ["PARGO_DATA"] = dumps({"x": 3})

    with pytest.raises(ValueError):
        run_foreach(task, utils.__name__)


@pytest.fixture
def hooks(monkeypatch):
    """Hooks are registered for the life of the process; give each test its own."""
    registered = []
    monkeypatch.setattr(pargo_hooks, "_before_task", registered)
    return registered


def test_before_task_hook_sees_the_task_before_it_runs(hooks, monkeypatch):
    seen = []

    @before_task
    def record(context: TaskContext):
        seen.append(context)

    # usable as a decorator: the hook is handed back
    assert callable(record)
    monkeypatch.setenv("PARGO_WORKFLOW", "testflow")
    environ["PARGO_DATA"] = dumps({"x": 3})

    result = run_step("double", utils.__name__)

    # x as it was before the task doubled it
    assert seen == [TaskContext("testflow", "double", utils.__name__, {"x": 3})]
    assert result["x"] == 6


def test_before_task_hook_covers_conditions_and_item_lists(hooks):
    seen = []
    before_task(lambda context: seen.append(context.task))
    run_when("choice", utils.__name__, {"x": 3})
    run_foreach("get_items", utils.__name__, {})
    assert seen == ["choice", "get_items"]


def test_before_task_hook_without_a_workflow(hooks, monkeypatch):
    """A pod from a manifest generated before the name was passed on has none."""
    seen = []
    before_task(seen.append)
    monkeypatch.delenv("PARGO_WORKFLOW", raising=False)
    run_step("double", utils.__name__, {"x": 3})
    assert seen[0].workflow is None


def test_before_task_hook_that_raises_fails_the_task(hooks):
    def refuse(context: TaskContext):
        raise RuntimeError("refused")

    before_task(refuse)
    with pytest.raises(RuntimeError, match="refused"):
        run_step("double", utils.__name__, {"x": 3})
