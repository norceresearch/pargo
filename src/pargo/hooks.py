"""Hooks: code an application runs around every task, without editing the tasks."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable


@dataclass(frozen=True)
class TaskContext:
    """What a hook is told about the task that is about to run."""

    workflow: str | None
    """Name of the workflow the task belongs to. `None` when unknown: a pod from a
    manifest generated before pargo passed the name on, or a task run outside a
    workflow."""
    task: str
    """Name of the task function."""
    module: str
    """Module the task function is imported from."""
    data: dict[str, Any]
    """The parameters as they stand before the task, and its item inside a `Foreach`."""


Hook = Callable[[TaskContext], None]

_before_task: list[Hook] = []


def before_task(hook: Hook) -> Hook:
    """Register `hook` to run right before every task: steps, `When` conditions and
    `Foreach` item lists alike, locally and on Argo.

    Each task on Argo runs in a pod of its own, so register at import time, in a
    module that the task's module imports. The hook runs in the task's process, with
    its environment and secrets, and an exception it raises fails the task.

    Returns `hook`, so it can be used as a decorator.
    """
    _before_task.append(hook)
    return hook
