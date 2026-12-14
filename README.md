# What is Pargo?

[![CI](https://github.com/norceresearch/pargo/actions/workflows/CI.yml/badge.svg?branch=main)](https://github.com/norceresearch/pargo/actions/workflows/CI.yml)
[![PyPI](https://img.shields.io/pypi/v/pargo.svg)](https://pypi.org/project/pargo)
[![Downloads](https://pepy.tech/badge/pargo/month)](https://pepy.tech/project/pargo)
[![License](https://img.shields.io/github/license/norceresearch/pargo.svg)](https://github.com/norceresearch/pargo/blob/main/LICENSE)

Pargo is a lightweight Python library for creating Argo Workflows. Key features:

- Generate manifests that can be synced to Argo Workflows using GitOps such as Flux or ArgoCD.
- Generate cron-templates when `schedules` is provided for scheduled execution.
- Generate sensor-templates when `trigger_on` is provided for triggered execution.
- Local execution of individual workflows with pure Python for simple development and debugging

The library is inspired by [`metaflow`](https://github.com/Netflix/metaflow) and the [AWS CDK for defining step functions](https://docs.aws.amazon.com/cdk/api/v2/docs/aws-cdk-lib.aws_stepfunctions-readme.html). It provides a simple way of executing python code locally or remotely on Argo Workflows. It is not a library to generate all-purpose Argo manifests using python. Then the [hera project](https://github.com/argoproj-labs/hera) is a much better alternative, for instance to make DAGs that don't not run sequentially.

# Installation

Can be installed from git. Should be available on PyPI soon.

# Documentation

[API Documentation](https://norceresearch.github.io/pargo/pargo.html)

# Basic usage

```python
from pargo import Workflow

def echo():
    print("Print. Or print not. There is no try.")

basicflow = (
    Workflow.new(name="basicflow")
    .next(echo)
)


if __name__ == "__main__":
    basicflow.run()
```

The workflow can now be run locally by executing the script, `python echoflow.py`

# Parameters

It is possible to provide input parameters to workflows. Parameters can also be passed to subsequent steps by letting task functions return a dict with named parameters.

```python
from pargo import Workflow

def double(x: int):
    return {"x":2*x}

doubleflow = (
    Workflow.new(
        name="doubleflow",
        parameters={"x": 1},
    )
    .next(double)
    .next(double)
)


if __name__ == "__main__":
    doubleflow.run()
```

When the workflow is finished, `x=4`.

# Foreach

Steps can be executed for each item:

```python
from pargo import Foreach, Workflow

def echo_item(item: str):
    print(item)

(
    Workflow.new(name="foreachflow")
    .next(Foreach(["Hello","World"]).then(echo_item))
)
```

This runs in parallel remotely and in sequence locally. To limit the number of pods executed in parallel, `parallelism` can be set for the full Workflow or individual steps:

```python
from pargo import Foreach, Workflow

def echo_item(item: str):
    print(item)

(
    Workflow.new(name="foreachflow",parallelism=5) # Up to five pods can run in parallel
    .next(Foreach(["Hello","World"]).then(echo_item,parallelism=1)) # Only run one pod concurrently for this step
)
```

# When

Steps can be executed conditionally

```python
from pargo import When, Workflow
import random

def choice():
    return random.choice([True, False])

def echo_when_true():
    print("Wow, it was True")

def echo_when_false():
    print("Oh no, it was False")

(
    Workflow.new(name="contitionalflow")
    .next(When(choice).then(echo_when_true))
    .next(When(choice).then(echo_when_true).otherwise(echo_when_false))
)
```

In the first step, the task is executed if the choice is `True`. Since no `otherwise` step is provided, nothing is done if the choice is `False` and the wokflow moves to the next step. The second step conditionally executes one of the tasks based on the choice result.

# Sub-workflows

A step can launch other workflows instead of a python task. A list of workflows
runs in parallel:

```python
from pargo import Workflow

(
    Workflow.new(name="groupflow", parallelism=3) # At most three children at a time
    .next([collect_a, collect_b, collect_c])
    .next(process)
)
```

By default a failing child fails the parent, so `process` never runs. Set
`continue_on_failure` when the downstream steps should run on whatever data did
arrive:

```python
(
    Workflow.new(name="groupflow", parallelism=3)
    .next([collect_a, collect_b, collect_c], continue_on_failure=True)
    .next(process)
)
```

This maps to `continueOn: {failed: true}` on each child step. The failed child
still shows as failed, both in the parent's step and on its own `Workflow`, but the
parent itself ends up `Succeeded`. Argo has no way to keep the parent `Failed` while
still running the steps after it (argoproj/argo-workflows#12530).

A `continue_on_failure` step leaves the parent green whatever its children did, so
anything the parent should say about a child that did not deliver has to come from
the parent's own tasks. See [Hooks](#hooks) for a way to do that for every workflow
at once.

# Memoization

When several parents share a child, set `memoize` on the child so it runs once per
window rather than once per parent:

```python
collect_a = Workflow.new(name="collect-a", memoize="20h").next(download)

Workflow.new(name="report-x").next([collect_a, collect_b]).next(report_x)
Workflow.new(name="report-y").next([collect_a, collect_c]).next(report_y)
```

A parent that finds a successful run of `collect-a` younger than 20 hours reuses it
instead of launching a new one. Parents that start at the same time queue on a mutex
named after the child, so the second one reuses the run the first one made. Failed
runs are not cached. Standalone and local runs neither read nor write the cache.

Argo keeps the cache in a ConfigMap (`pargo-memoize`, override with
`PARGO_MEMOIZE_CONFIGMAP`) and creates it on first use, so the workflow controller
needs `create` and `update` on configmaps in the workflow namespace. In the Helm
chart that is `controller.rbac.writeConfigMaps: true`.

# Labels

`labels` go on the WorkflowTemplate and, through `workflowMetadata`, on every
Workflow run from it, whether by cron, sensor, parent or a manual submit. That makes
them usable as filters in the Argo UI:

```python
Workflow.new(name="report-x", labels={"kind": "report"})
```

# Inspecting a workflow

`nodes` is what a workflow is made of, in the order `next` added it: a `StepNode`
for a task, a `WorkflowNode` for a step that launches other workflows, a `When` or
a `Foreach`. It is a copy; `next` stays the only way to change a workflow.

```python
from pargo import WorkflowNode

tolerated = [
    child.name
    for node in groupflow.nodes
    if isinstance(node, WorkflowNode) and node.continue_on_failure
    for child in node.task
]
```

`child_workflows` is the shorthand for every workflow launched, across all steps.

# Hooks

A hook runs right before every task: steps, `When` conditions and `Foreach` item
lists alike, locally and on Argo. It is for what an application wants around all of
its workflows without writing it into each task.

```python
from pargo import TaskContext, before_task

@before_task
def announce(context: TaskContext):
    print(f"{context.workflow}: starting {context.task} with {context.data}")
```

`context.workflow` is the name of the workflow the task belongs to, which together
with `nodes` tells a hook where in the workflow it is. Each task on Argo runs in a
pod of its own, so register hooks at import time, in a module that every task's
module imports. A hook runs in the task's process, with its environment and
secrets, and an exception it raises fails the task.

Pods read the workflow's name from `PARGO_WORKFLOW`, which is written into the
manifests. A pod from a manifest generated before that has `context.workflow` as
`None`.

# Configuration

Generated manifests target the `argo-workflows` namespace and the `argo-service-account`
service account. Override either for your own cluster:

```bash
PARGO_NAMESPACE=argo PARGO_SERVICE_ACCOUNT=default pargo generate myflow.py
```

Or set them from Python before generating, e.g. `pargo.config.NAMESPACE = "argo"`.
