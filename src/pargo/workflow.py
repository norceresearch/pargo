from __future__ import annotations

from copy import deepcopy
from json import dumps
from os import environ
from pathlib import Path
from typing import Any, Callable, Literal

from loguru import logger
from pydantic import BaseModel, Field
from yaml import safe_dump

from .argo_types.cron import (
    CronWorkflow,
    CronWorkflowSpec,
)
from .argo_types.primitives import (
    Metadata,
    Parameter,
    PodGC,
    PodMetadata,
    RetryStrategy,
    TemplateRef,
    TTLStrategy,
)
from .argo_types.workflows import (
    ScriptTemplate,
    StepsTemplate,
    Task,
    WorkflowResource,
    WorkflowSpec,
)
from .nodes.node import Node
from .nodes.run import pargo_path
from .nodes.step import StepNode
from .nodes.workflow import WorkflowNode
from .sensor import Sensor
from .trigger_condition import Condition


class Workflow(BaseModel):
    """
    Class for creating Pargo workflows.
    """

    name: str = Field(
        description="Name of the workflow",
        pattern=r"^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$",
        max_length=63,
    )
    parameters: dict[str, Any] = Field(
        default={},
        description="Named parameters that are available for the workflow tasks.",
    )
    image: str = Field(
        default="python:3.11",  # FIXME Don't make sense as Pargo is not in this image
        description="Name of image to pull.",
    )
    image_pull_policy: Literal["Always", "IfNotPresent", "Never", None] = Field(
        default="Always", description="Pull policy for `image`."
    )
    schedules: list[str] | None = Field(
        default=None,
        description="Set scheduled execution. Creates an additional cron-manifest when provided.",
    )
    schedules_parameters: dict[str, Any] | None = Field(
        default=None,
        description="Input parameters to the workflow when triggered by schedules. Applied to all schedules runs. If None, `parameters` is applied.",
    )
    timezone: str | None = Field(
        default=None,
        description="IANA timezone `schedules` are evaluated in, e.g. `Europe/Oslo`. If None, the Argo controller's local time is used.",
    )
    secrets: list[str] | None = Field(default=None, description="")
    trigger_on: Workflow | Condition | None = Field(
        default=None,
        description="Set triggered execution by providing upstream workflow(s) this workflow depends on. Creates an additional sensor-manifest when provided.",
    )
    trigger_on_parameters: list[dict[str, Any]] | None = Field(
        default=None,
        description="Input parameters to the workflow when triggered by upstream workflows. Must match the length of `trigger_on`",
    )
    trigger_resets: list[str] | None = Field(
        default=None,
        description="Resets each trigger condition at the given cron. Must match the length of `trigger_on`.",
    )
    parallelism: int | None = Field(
        default=None,
        description="Maximum number of parallel containers running at the same time. Default (None) uses the maximum set by the service.",
    )
    pod_metadata: None | PodMetadata = Field(default=None, description="")
    labels: dict[str, str] | None = Field(
        default=None,
        description="Labels on the WorkflowTemplate and on every Workflow run from it, however it was started.",
    )
    retry: int | RetryStrategy | None = Field(
        default=2, description="Set the number of retries or the full retry strategy."
    )
    memoize: str | None = Field(
        default=None,
        pattern=r"^(\d+(\.\d+)?(ns|us|µs|ms|s|m|h))+$",
        description="Max age, e.g. `20h`, of a successful run that a parent launching this workflow as a child reuses instead of running it again. Concurrent parents wait on each other rather than both running it. Has no effect on standalone or local runs.",
    )
    _nodes: list[Node] = []

    _annotations = __annotations__

    @classmethod
    def new(cls, name: str, **kwargs) -> Workflow:
        """
        Create a new `Workflow` instance using `Workflow.new(name="myworkflow")`.
        """
        return cls(name=name, **kwargs)

    def model_post_init(self, __context):
        if isinstance(self.trigger_on, Workflow):
            self.trigger_on = Condition(items=[self.trigger_on.name])

        if self.trigger_on_parameters:
            if len(self.trigger_on_parameters) != len(self.trigger_on):
                raise ValueError(
                    "trigger_on_parameters must be same length as number of OR statements when defined."
                )

        if self.trigger_resets:
            if len(self.trigger_resets) != len(self.trigger_on):
                raise ValueError(
                    "trigger_resets must be same length as number of OR statements when defined."
                )

    @property
    def trigger_condition(self) -> Condition | None:
        """
        trigger_on as it is actually stored.

        The field accepts a bare Workflow for convenience, which
        model_post_init replaces with a single-item Condition, so a read
        never yields a Workflow. Reading through here says that in the type
        instead of leaving every caller to narrow the union itself.
        """
        if isinstance(self.trigger_on, Workflow):
            return Condition(items=[self.trigger_on.name])
        return self.trigger_on

    @property
    def nodes(self) -> tuple[Node, ...]:
        """
        The stages of the workflow, in the order `next` added them.

        For reading what a workflow is made of: which tasks it runs, which
        workflows it launches and whether it tolerates their failure. A copy, so
        `next` stays the only way to change a workflow.
        """
        return tuple(self._nodes)

    @property
    def child_workflows(self) -> list[Workflow]:
        """
        Workflows this one launches as children, across all of its stages.
        """
        return [
            workflow
            for node in self.nodes
            if isinstance(node, WorkflowNode)
            for workflow in node.task
        ]

    @property
    def data_path(self):
        data_path = pargo_path() / self.name
        data_path.mkdir(exist_ok=True, parents=True)
        return data_path / "data.json"

    def next(
        self, node: Node | Callable | Workflow | list[Workflow], **kwargs
    ) -> Workflow:
        """Add tasks or Nodes to the workflow. Callable tasks are converted to StepNodes."""
        if callable(node):
            node = StepNode(task=node, **kwargs)
        elif isinstance(node, Workflow):
            node = WorkflowNode(task=[node], **kwargs)
        elif isinstance(node, list) and all(isinstance(w, Workflow) for w in node):
            node = WorkflowNode(task=node, **kwargs)
        self._nodes.append(node)
        return self

    def run(self, parameters: dict[str, Any] | None = None):
        """Run the workflow locally."""
        logger.info(f"Workflow {self.name} started")

        data = deepcopy(self.parameters)
        if parameters:  # Override default parameters
            data.update((k, parameters[k]) for k in data.keys() & parameters.keys())

        self.data_path.write_text(dumps(data))
        # What a pod reads its workflow's name from, so hooks see the same
        # locally. Restored afterwards: this may be a child of a running workflow.
        parent = environ.get("PARGO_WORKFLOW")
        environ["PARGO_WORKFLOW"] = self.name
        try:
            for step in self._nodes:
                data = step.run(data)
                self.data_path.write_text(dumps(data))
        finally:
            if parent is None:
                del environ["PARGO_WORKFLOW"]
            else:
                environ["PARGO_WORKFLOW"] = parent
        logger.info("Workflow ended")

    def to_argo(self):
        """Generate a pydantic model of the workflow."""
        steps = StepsTemplate(name="main", steps=[])
        arguments = None
        templates = []
        for ind, node in enumerate(self._nodes):
            t = node.get_templates(
                step_counter=ind,
                default_image=self.image,
                image_pull_policy=self.image_pull_policy,
                default_secrets=self.secrets,
                default_parameters=self.parameters,
                default_retry=self.retry,
            )
            s = Task(
                name=f"step-{ind}-{node.argo_name}",
                template=f"step-{ind}-{node.argo_name}",
                arguments=arguments,
            )
            steps.steps.append([s])
            templates.extend(t)
            arguments = self._next_argument(ind, node.argo_name)

        # Every pod is told which workflow it runs in; hooks get it as
        # TaskContext.workflow
        for template in templates:
            if isinstance(template, ScriptTemplate) and template.script.env is not None:
                template.script.env.append(
                    Parameter(name="PARGO_WORKFLOW", value=self.name)
                )

        spec = WorkflowSpec(
            entrypoint="main",
            arguments={
                "parameters": [
                    {"name": k, "value": dumps(v), "default": dumps(v)}
                    for k, v in self.parameters.items()
                ]
            },
            templates=[steps] + templates,
            ttlStrategy=TTLStrategy(),
            podGC=PodGC(),
            parallelism=self.parallelism,
            podMetadata=self.pod_metadata,
            workflowMetadata={"labels": self.labels} if self.labels else None,
        )

        wf = WorkflowResource(
            kind="WorkflowTemplate",
            metadata=Metadata(name=self.name, labels=self.labels),
            spec=spec,
        )
        return wf

    def to_yaml(self, path: Path | str = ""):  # FIXME write/dump ?
        """Write manifest(s) to run the workflow on Argo Workflows."""
        if isinstance(path, str):
            path = Path(path)
        wf = self.to_argo()
        yaml_str = wf.model_dump(exclude_none=True)
        Path(path / (self.name + ".yaml")).write_text(
            safe_dump(yaml_str, sort_keys=False),
            encoding="utf-8",
            newline="\n",
        )

        if self.schedules:
            self.to_yaml_cron(path=path)

        if self.trigger_on:
            sensor = Sensor(
                name=self.name,
                trigger_on=self.trigger_on,
                parameters=self.trigger_on_parameters,
                resets=self.trigger_resets,
            )
            sensor.to_yaml(path=path)

    def to_yaml_cron(self, path):  # FIXME write_cron_yaml/manifest?
        """Write manifest for scheduled execution on Argo Workflows."""
        if self.schedules_parameters:
            arguments = {
                "parameters": [
                    {"name": k, "value": dumps(v)}
                    for k, v in self.schedules_parameters.items()
                ]
            }
        else:
            arguments = None

        wf = CronWorkflow(
            metadata=Metadata(name=self.name),
            spec=CronWorkflowSpec(
                schedules=self.schedules,
                timezone=self.timezone,
                workflowSpec=WorkflowSpec(
                    workflowTemplateRef=TemplateRef(name=self.name), arguments=arguments
                ),
            ),
        )
        yaml_str = wf.model_dump(exclude_none=True)
        Path(path / (self.name + "-cron.yaml")).write_text(
            safe_dump(yaml_str, sort_keys=False),
            encoding="utf-8",
            newline="\n",
        )

    @staticmethod
    def _next_argument(ind: int, name: str):
        parameters = [
            Parameter(
                name="inputs",
                value=f"{{{{steps.step-{ind}-{name}.outputs.parameters.outputs}}}}",
            )
        ]
        return {"parameters": parameters}

    def __and__(self, other: Workflow | Condition) -> Condition:
        if isinstance(other, Workflow):
            if self.name == other.name:
                return Condition(items=[self.name])
            return Condition(items=[f"{self.name} && {other.name}"])
        else:
            if len(other.items) > 1:
                raise ValueError("Invalid: cannot do (A | B) & C")
            return Condition(items=[f"{self.name} && {other.items[0]}"])

    def __or__(self, other: Workflow | Condition) -> Condition:
        if isinstance(other, Workflow):
            if self.name == other.name:
                return Condition(items=[self.name])
            return Condition(items=[self.name, other.name])
        else:
            return Condition(items=[self.name] + other.items)

    def __repr__(self):
        return f"{self.__class__.__name__}<name={self.name}>"

    def __str__(self):
        return self.__repr__()

    def __hash__(self):
        return hash(
            getattr(self, attr)
            for attr in self._annotations
            if not isinstance(getattr(self, attr), dict)
        )


# Rebuilding the pydantic model after Workflow is defined
Condition.model_rebuild()
Sensor.model_rebuild()
WorkflowNode.model_rebuild()
